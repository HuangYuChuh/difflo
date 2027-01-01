package app

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"html"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter/kling"
	"github.com/HuangYuChuh/difflo/internal/gateway"
)

type klingOAuthSession struct {
	sessionID       string
	accountID       string
	region          kling.Region
	allowGeneration bool
	client          *kling.Client
	ln              net.Listener
	server          *http.Server
	origin          string
	authorizeURL    string
	state           string
	status          string // waiting, callback_received, verified, denied, expired, canceled, failed
	stage           string
	errMsg          string
	expiresAt       time.Time
	refreshed       bool
	cancelCtx       context.CancelFunc
	done            chan struct{}
}

type klingOAuthManager struct {
	catalog   *klingCatalogService
	refreshFn func(ctx context.Context, id string) (gateway.KlingConsoleAccount, error)
	mu        sync.Mutex
	closed    bool
	starting  map[string]bool
	sessions  map[string]*klingOAuthSession
}

func newKlingOAuthManager(catalog *klingCatalogService) *klingOAuthManager {
	return &klingOAuthManager{
		catalog:  catalog,
		starting: make(map[string]bool),
		sessions: make(map[string]*klingOAuthSession),
	}
}

func (m *klingOAuthManager) Close() error {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	m.closed = true
	active := make([]*klingOAuthSession, 0, len(m.sessions))
	for _, s := range m.sessions {
		active = append(active, s)
	}
	m.mu.Unlock()

	for _, s := range active {
		m.stopSessionListener(s)
	}
	return nil
}

func (m *klingOAuthManager) stopSessionListener(s *klingOAuthSession) {
	if s == nil {
		return
	}
	if s.cancelCtx != nil {
		s.cancelCtx()
	}
	if s.server != nil {
		drain, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = s.server.Shutdown(drain)
		cancel()
		_ = s.server.Close()
	}
	if s.ln != nil {
		_ = s.ln.Close()
	}
}

func (m *klingOAuthManager) start(ctx context.Context, accountID string, allowGeneration bool) (gateway.KlingOAuthStartResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	cleanID := strings.TrimSpace(accountID)
	m.catalog.mu.Lock()
	rec, ok := m.catalog.records[cleanID]
	provider := m.catalog.provider
	m.catalog.mu.Unlock()
	if !ok {
		return gateway.KlingOAuthStartResult{}, gateway.ErrKlingAccountNotFound
	}
	if provider == nil {
		return gateway.KlingOAuthStartResult{}, gateway.ErrServiceUnavailable
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return gateway.KlingOAuthStartResult{}, gateway.ErrServiceUnavailable
	}
	if existing, found := m.sessions[cleanID]; found {
		if existing.status == "waiting" && time.Now().Before(existing.expiresAt) {
			if existing.allowGeneration == allowGeneration {
				res := gateway.KlingOAuthStartResult{
					SessionID:       existing.sessionID,
					AccountID:       existing.accountID,
					Region:          string(existing.region),
					AllowGeneration: existing.allowGeneration,
					AuthorizeURL:    existing.authorizeURL,
					CallbackOrigin:  existing.origin,
					ExpiresAt:       existing.expiresAt,
					Stage:           existing.stage,
				}
				m.mu.Unlock()
				return res, nil
			}
			m.mu.Unlock()
			return gateway.KlingOAuthStartResult{}, fmt.Errorf("%w: active authorization session has different scope", gateway.ErrKlingOAuthConflict)
		}
		if existing.status == "callback_received" {
			m.mu.Unlock()
			return gateway.KlingOAuthStartResult{}, fmt.Errorf("%w: authorization callback is being verified", gateway.ErrKlingOAuthConflict)
		}
		m.stopSessionListener(existing)
		delete(m.sessions, cleanID)
	}
	if m.starting[cleanID] {
		m.mu.Unlock()
		return gateway.KlingOAuthStartResult{}, fmt.Errorf("%w: authorization start is already in progress", gateway.ErrKlingOAuthConflict)
	}
	m.starting[cleanID] = true
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		delete(m.starting, cleanID)
		m.mu.Unlock()
	}()

	client, err := provider.NewLoginClient(cleanID, allowGeneration)
	if err != nil {
		return gateway.KlingOAuthStartResult{}, fmt.Errorf("%w: %s", gateway.ErrInvalidRequest, gateway.SanitizeMessage(err.Error()))
	}

	waiting, err := client.ResumeLogin(cleanID)
	if err != nil {
		_, stage, msg := kling.SafeLoginFailure(err)
		return gateway.KlingOAuthStartResult{}, fmt.Errorf("%w: [%s] %s", gateway.ErrKlingOAuthConflict, stage, msg)
	}

	addr := "127.0.0.1:0"
	if waiting != nil {
		u, parseErr := url.Parse(waiting.RedirectURI)
		if parseErr != nil || u.Host == "" {
			return gateway.KlingOAuthStartResult{}, fmt.Errorf("%w: pending callback address is invalid", gateway.ErrKlingOAuthConflict)
		}
		addr = u.Host
	}

	ln, err := net.Listen("tcp4", addr)
	if err != nil {
		return gateway.KlingOAuthStartResult{}, fmt.Errorf("%w: unable to bind loopback OAuth listener", gateway.ErrKlingOAuthConflict)
	}

	origin := "http://" + ln.Addr().String()
	loginReq := waiting
	if loginReq == nil {
		loginReq, err = client.BeginLogin(ctx, cleanID, origin+kling.DefaultOAuthCallbackPath)
		if err != nil {
			_ = ln.Close()
			_, stage, msg := kling.SafeLoginFailure(err)
			if stage == "login_pending" || stage == "clock_skew" || stage == "permissions" {
				return gateway.KlingOAuthStartResult{}, fmt.Errorf("%w: [%s] %s", gateway.ErrKlingOAuthConflict, stage, msg)
			}
			return gateway.KlingOAuthStartResult{}, fmt.Errorf("[%s] %s", stage, msg)
		}
	}

	authURL, parseErr := url.Parse(loginReq.AuthorizeURL)
	state := ""
	if parseErr == nil {
		state = authURL.Query().Get("state")
	}
	if parseErr != nil || state == "" {
		_ = ln.Close()
		return gateway.KlingOAuthStartResult{}, errors.New("kling oauth: invalid authorization URL")
	}

	sessCtx, cancelCtx := context.WithCancel(context.Background())
	sess := &klingOAuthSession{
		sessionID:       "koauth_" + rand.Text(),
		accountID:       cleanID,
		region:          kling.Region(rec.Region),
		allowGeneration: allowGeneration,
		client:          client,
		ln:              ln,
		origin:          origin,
		authorizeURL:    loginReq.AuthorizeURL,
		state:           state,
		status:          "waiting",
		stage:           "waiting",
		expiresAt:       loginReq.ExpiresAt,
		cancelCtx:       cancelCtx,
		done:            make(chan struct{}),
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET "+kling.DefaultOAuthCallbackPath, func(w http.ResponseWriter, r *http.Request) {
		m.handleLoopbackCallback(sessCtx, sess, w, r)
	})
	srv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		MaxHeaderBytes:    32 << 10,
	}
	sess.server = srv

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		m.stopSessionListener(sess)
		return gateway.KlingOAuthStartResult{}, gateway.ErrServiceUnavailable
	}
	if displaced, exists := m.sessions[cleanID]; exists && displaced != sess {
		m.stopSessionListener(displaced)
	}
	m.sessions[cleanID] = sess
	m.mu.Unlock()

	go func() {
		defer close(sess.done)
		_ = srv.Serve(ln)
	}()

	return gateway.KlingOAuthStartResult{
		SessionID:       sess.sessionID,
		AccountID:       sess.accountID,
		Region:          string(sess.region),
		AllowGeneration: sess.allowGeneration,
		AuthorizeURL:    sess.authorizeURL,
		CallbackOrigin:  sess.origin,
		ExpiresAt:       sess.expiresAt,
		Stage:           sess.stage,
	}, nil
}

func (m *klingOAuthManager) handleLoopbackCallback(ctx context.Context, sess *klingOAuthSession, w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Referrer-Policy", "no-referrer")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Type", "text/html; charset=utf-8")

	if "http://"+r.Host != sess.origin || r.URL.IsAbs() {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte("<!doctype html><html><body><h2>Invalid callback host</h2></body></html>"))
		return
	}
	q := r.URL.Query()
	if len(q["state"]) != 1 || !kling.ConstantTimeStateEqual(sess.state, q.Get("state")) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte("<!doctype html><html><body><h2>OAuth state mismatch</h2></body></html>"))
		return
	}

	rawQuery := r.URL.RawQuery
	status, stage, errMsg := m.completeSession(ctx, sess, rawQuery)
	if status == "verified" {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("<!doctype html><html><body><h2>Kling account authorized</h2><p>You can close this tab and return to Difflo Console.</p></body></html>"))
		return
	}
	code := http.StatusBadGateway
	if status == "denied" {
		code = http.StatusForbidden
	} else if status == "expired" {
		code = http.StatusGone
	}
	w.WriteHeader(code)
	_, _ = fmt.Fprintf(w, "<!doctype html><html><body><h2>Authorization %s</h2><p>Stage: %s</p><p>%s</p></body></html>",
		html.EscapeString(status), html.EscapeString(stage), html.EscapeString(gateway.SanitizeMessage(errMsg)))
}

func (m *klingOAuthManager) completeSession(ctx context.Context, sess *klingOAuthSession, rawQuery string) (string, string, string) {
	m.mu.Lock()
	if sess.status != "waiting" {
		st, stage, em := sess.status, sess.stage, sess.errMsg
		m.mu.Unlock()
		return st, stage, em
	}
	if !time.Now().Before(sess.expiresAt) {
		sess.status = "expired"
		sess.stage = "expired"
		sess.errMsg = "authorization session expired"
		m.mu.Unlock()
		go m.stopSessionListener(sess)
		return "expired", "expired", "authorization session expired"
	}
	sess.status = "callback_received"
	sess.stage = "callback_received"
	m.mu.Unlock()

	fullCallback := sess.origin + kling.DefaultOAuthCallbackPath + "?" + rawQuery
	_, err := sess.client.CompleteLogin(ctx, sess.accountID, fullCallback)
	if err != nil {
		_, stage, msg := kling.SafeLoginFailure(err)
		nextStatus := "failed"
		if stage == "denied" {
			nextStatus = "denied"
		} else if stage == "expired" {
			nextStatus = "expired"
		}
		m.mu.Lock()
		sess.status = nextStatus
		sess.stage = stage
		sess.errMsg = msg
		m.mu.Unlock()
		go m.stopSessionListener(sess)
		return nextStatus, stage, msg
	}

	m.mu.Lock()
	sess.status = "verified"
	sess.stage = "verified"
	sess.errMsg = ""
	m.mu.Unlock()

	// Hot-reload binding and live metadata into provider + ledger immediately.
	m.refreshAfterVerify(ctx, sess)
	go m.stopSessionListener(sess)
	return "verified", "verified", ""
}

func (m *klingOAuthManager) refreshAfterVerify(ctx context.Context, sess *klingOAuthSession) *gateway.KlingConsoleAccount {
	m.mu.Lock()
	already := sess.refreshed
	m.mu.Unlock()
	if already {
		return nil
	}
	refreshCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	if m.refreshFn != nil {
		view, err := m.refreshFn(refreshCtx, sess.accountID)
		if err != nil {
			return nil
		}
		m.mu.Lock()
		sess.refreshed = true
		m.mu.Unlock()
		return &view
	}
	acc, err := m.catalog.RefreshAccount(refreshCtx, sess.accountID)
	if err != nil {
		return nil
	}
	m.mu.Lock()
	sess.refreshed = true
	m.mu.Unlock()
	view := toGatewayKlingAccount(acc, m.catalog.provider)
	return &view
}

func (m *klingOAuthManager) status(ctx context.Context, accountID string) (gateway.KlingOAuthStatusResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	cleanID := strings.TrimSpace(accountID)
	m.catalog.mu.Lock()
	_, ok := m.catalog.records[cleanID]
	m.catalog.mu.Unlock()
	if !ok {
		return gateway.KlingOAuthStatusResult{}, gateway.ErrKlingAccountNotFound
	}

	m.mu.Lock()
	sess, found := m.sessions[cleanID]
	if !found {
		m.mu.Unlock()
		return gateway.KlingOAuthStatusResult{
			AccountID: cleanID,
			Status:    "idle",
			Stage:     "idle",
		}, nil
	}
	if sess.status == "waiting" && !time.Now().Before(sess.expiresAt) {
		sess.status = "expired"
		sess.stage = "expired"
		sess.errMsg = "authorization session expired"
		go m.stopSessionListener(sess)
	}
	exp := sess.expiresAt
	res := gateway.KlingOAuthStatusResult{
		SessionID:       sess.sessionID,
		AccountID:       sess.accountID,
		Status:          sess.status,
		Stage:           sess.stage,
		AllowGeneration: sess.allowGeneration,
		ExpiresAt:       &exp,
		Error:           sess.errMsg,
	}
	needRefresh := sess.status == "verified" && !sess.refreshed
	m.mu.Unlock()

	if needRefresh {
		res.Account = m.refreshAfterVerify(ctx, sess)
	}
	return res, nil
}

func (m *klingOAuthManager) submitCallback(ctx context.Context, accountID, callbackURL string) (gateway.KlingOAuthStatusResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	cleanID := strings.TrimSpace(accountID)
	m.mu.Lock()
	sess, found := m.sessions[cleanID]
	if !found {
		m.mu.Unlock()
		return gateway.KlingOAuthStatusResult{}, fmt.Errorf("%w: no active OAuth session for account", gateway.ErrKlingOAuthConflict)
	}
	if sess.status != "waiting" {
		m.mu.Unlock()
		return gateway.KlingOAuthStatusResult{}, fmt.Errorf("%w: OAuth session is not waiting for a callback", gateway.ErrKlingOAuthConflict)
	}
	if !time.Now().Before(sess.expiresAt) {
		sess.status = "expired"
		sess.stage = "expired"
		sess.errMsg = "authorization session expired"
		m.mu.Unlock()
		go m.stopSessionListener(sess)
		return gateway.KlingOAuthStatusResult{}, fmt.Errorf("%w: authorization session expired", gateway.ErrKlingOAuthConflict)
	}
	origin := sess.origin
	state := sess.state
	exp := sess.expiresAt
	m.mu.Unlock()

	// Validate callback URL strictly without exposing the raw callback URL or code in errors/logs.
	rawQuery, err := kling.ParseManualCallbackQuery(origin, state, callbackURL)
	if err != nil {
		return gateway.KlingOAuthStatusResult{}, fmt.Errorf("%w: %s", gateway.ErrInvalidRequest, err.Error())
	}

	status, stage, errMsg := m.completeSession(ctx, sess, rawQuery)
	res := gateway.KlingOAuthStatusResult{
		SessionID:       sess.sessionID,
		AccountID:       sess.accountID,
		Status:          status,
		Stage:           stage,
		AllowGeneration: sess.allowGeneration,
		ExpiresAt:       &exp,
		Error:           errMsg,
	}
	if status == "verified" {
		res.Account = m.refreshAfterVerify(ctx, sess)
	}
	return res, nil
}

func (m *klingOAuthManager) cancel(_ context.Context, accountID string) (gateway.KlingOAuthStatusResult, error) {
	cleanID := strings.TrimSpace(accountID)
	m.catalog.mu.Lock()
	_, ok := m.catalog.records[cleanID]
	m.catalog.mu.Unlock()
	if !ok {
		return gateway.KlingOAuthStatusResult{}, gateway.ErrKlingAccountNotFound
	}

	m.mu.Lock()
	sess, found := m.sessions[cleanID]
	if !found {
		m.mu.Unlock()
		return gateway.KlingOAuthStatusResult{
			AccountID: cleanID,
			Status:    "canceled",
			Stage:     "canceled",
		}, nil
	}
	sess.status = "canceled"
	sess.stage = "canceled"
	sess.errMsg = ""
	state := sess.state
	client := sess.client
	sid := sess.sessionID
	m.mu.Unlock()

	m.stopSessionListener(sess)
	if client != nil && state != "" {
		_ = client.CancelLogin(cleanID, state)
	}
	return gateway.KlingOAuthStatusResult{
		SessionID: sid,
		AccountID: cleanID,
		Status:    "canceled",
		Stage:     "canceled",
	}, nil
}
