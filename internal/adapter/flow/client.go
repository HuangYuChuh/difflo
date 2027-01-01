package flow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/HuangYuChuh/difflo/internal/vault"
)

const (
	rpcCreateProject = "jHPbke"
	rpcGenerateImage = "ogiZ0b"
	rpcResolveMedia  = "as29s"

	batchExecutePath     = "/_/AiSandboxAngularFrontend/data/batchexecute"
	bootstrapCacheTTL    = 300 * time.Second
	defaultProjectTitle  = "Difflo"
	defaultFlowUserAgent = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/136.0.0.0 Safari/537.36"
	maxBatchExecuteBytes = 32 << 20
	minRedactedCookieLen = 6
	maxXSRFRetryAttempts = 1
)

var (
	ErrAccountNotConfigured = errors.New("flow: account not configured")
	ErrSessionMissing       = errors.New("flow: session missing in vault")
	ErrUnauthorized         = errors.New("flow: unauthorized")
	ErrInsufficientQuota    = errors.New("flow: insufficient quota")
	ErrRateLimited          = errors.New("flow: rate limited")
	ErrBadRequest           = errors.New("flow: bad request")
	ErrUpstreamTransient    = errors.New("flow: upstream transient error")

	blPattern  = regexp.MustCompile(`boq_labs-ai-sandbox-frontend_[A-Za-z0-9_.-]+`)
	sidPattern = regexp.MustCompile(`"FdrFJe"\s*:\s*"(-?[0-9]+)"`)
	atPattern  = regexp.MustCompile(`"SNlM0e"\s*:\s*("(?:[^"\\]|\\.)*")`)
)

type bootstrapKey struct {
	accountID  string
	sourcePath string
}

type bootstrapMeta struct {
	bl        string
	sid       string
	at        string
	fetchedAt time.Time
}

type rpcClient struct {
	vault    vault.Vault
	sessions *SessionManager
	clock    func() time.Time

	mu        sync.Mutex
	bootstrap map[bootstrapKey]bootstrapMeta
}

func newRPCClient(v vault.Vault, sessions *SessionManager, clock func() time.Time) *rpcClient {
	if clock == nil {
		clock = time.Now
	}
	return &rpcClient{
		vault:     v,
		sessions:  sessions,
		clock:     clock,
		bootstrap: make(map[bootstrapKey]bootstrapMeta),
	}
}

func (c *rpcClient) now() time.Time {
	return c.clock().UTC()
}

func (c *rpcClient) getCachedBootstrap(accountID, sourcePath string) (bootstrapMeta, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	meta, ok := c.bootstrap[bootstrapKey{accountID: accountID, sourcePath: sourcePath}]
	if !ok {
		return bootstrapMeta{}, false
	}
	if c.now().Sub(meta.fetchedAt) >= bootstrapCacheTTL {
		delete(c.bootstrap, bootstrapKey{accountID: accountID, sourcePath: sourcePath})
		return bootstrapMeta{}, false
	}
	return meta, true
}

func (c *rpcClient) setCachedBootstrap(accountID, sourcePath string, meta bootstrapMeta) {
	c.mu.Lock()
	defer c.mu.Unlock()
	meta.fetchedAt = c.now()
	c.bootstrap[bootstrapKey{accountID: accountID, sourcePath: sourcePath}] = meta
}

func (c *rpcClient) invalidateBootstrap(accountID, sourcePath string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.bootstrap, bootstrapKey{accountID: accountID, sourcePath: sourcePath})
}

func (c *rpcClient) fetchBootstrap(
	ctx context.Context,
	accountID string,
	baseURL *url.URL,
	vaultKey string,
	httpClient *http.Client,
	sourcePath string,
	userAgent string,
	extraSecrets []string,
) (bootstrapMeta, error) {
	if meta, ok := c.getCachedBootstrap(accountID, sourcePath); ok {
		return meta, nil
	}

	normPath := normalizeSourcePath(sourcePath)
	initialCookieHeader, sess, cookies, secrets, err := c.loadAccountSession(ctx, accountID, vaultKey, "https://"+flowCookieHost+normPath, extraSecrets)
	if err != nil {
		return bootstrapMeta{}, err
	}

	client := noRedirectClient(httpClient)
	basePath := strings.TrimRight(baseURL.Path, "/")
	currentURL := *baseURL
	currentURL.Path = basePath + normPath
	currentURL.RawQuery = ""
	currentURL.Fragment = ""

	refererURL := *baseURL
	refererURL.Path = basePath + "/"
	refererURL.RawQuery = ""
	refererURL.Fragment = ""

	now := c.now()
	origCookies := slices.Clone(cookies)

	for hop := 0; hop <= maxValidationRedirects; hop++ {
		cookiePath := currentURL.Path
		if basePath != "" && strings.HasPrefix(cookiePath, basePath+"/") {
			cookiePath = strings.TrimPrefix(cookiePath, basePath)
		}
		if cookiePath == "" || !strings.HasPrefix(cookiePath, "/") {
			cookiePath = normPath
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, currentURL.String(), nil)
		if err != nil {
			return bootstrapMeta{}, fmt.Errorf("flow: build bootstrap request: %s", redactSecrets(err.Error(), secrets...))
		}
		header := initialCookieHeader
		if hop > 0 {
			header = CookieHeaderForURL(cookies, "https://"+flowCookieHost+cookiePath, now)
		}
		if header != "" {
			req.Header.Set("Cookie", header)
		}
		req.Header.Set("Referer", refererURL.String())
		req.Header.Set("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8")
		req.Header.Set("User-Agent", chooseUserAgent(userAgent))

		resp, err := client.Do(req)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return bootstrapMeta{}, fmt.Errorf("%w: %s", ctxErr, redactSecrets(err.Error(), secrets...))
			}
			return bootstrapMeta{}, &APIError{
				Kind:    ErrUpstreamTransient,
				Code:    "flow_upstream_transient",
				Message: redactSecrets(err.Error(), secrets...),
			}
		}

		if authErr := c.checkAuthResponse(accountID, sess, resp); authErr != nil {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
			_ = resp.Body.Close()
			return bootstrapMeta{}, &APIError{
				Kind:       ErrUnauthorized,
				Cause:      authErr,
				StatusCode: resp.StatusCode,
				Code:       "flow_unauthorized",
				Message:    redactSecrets(authErr.Error(), secrets...),
			}
		}

		cookies = ApplySetCookies(cookies, resp.Cookies(), flowCookieHost, now)
		secrets = appendCookieSecrets(secrets, cookies)

		if resp.StatusCode >= 300 && resp.StatusCode < 400 {
			loc := strings.TrimSpace(resp.Header.Get("Location"))
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
			_ = resp.Body.Close()

			if loc == "" {
				c.persistRotatedCookies(accountID, vaultKey, sess, origCookies, cookies, now)
				return bootstrapMeta{}, &APIError{
					Kind:       ErrUnauthorized,
					StatusCode: resp.StatusCode,
					Code:       "flow_unauthorized",
					Message:    "redirect response missing Location header",
				}
			}
			nextURL, parseErr := currentURL.Parse(loc)
			if parseErr != nil || nextURL.Host == "" {
				c.persistRotatedCookies(accountID, vaultKey, sess, origCookies, cookies, now)
				return bootstrapMeta{}, &APIError{
					Kind:       ErrUnauthorized,
					StatusCode: resp.StatusCode,
					Code:       "flow_unauthorized",
					Message:    "invalid redirect target",
				}
			}
			if !strings.EqualFold(nextURL.Scheme, baseURL.Scheme) || !strings.EqualFold(nextURL.Host, baseURL.Host) {
				c.persistRotatedCookies(accountID, vaultKey, sess, origCookies, cookies, now)
				return bootstrapMeta{}, &APIError{
					Kind:       ErrUnauthorized,
					StatusCode: resp.StatusCode,
					Code:       "flow_unauthorized",
					Message:    fmt.Sprintf("redirected to foreign host %s", nextURL.Host),
				}
			}
			if hop == maxValidationRedirects {
				c.persistRotatedCookies(accountID, vaultKey, sess, origCookies, cookies, now)
				return bootstrapMeta{}, &APIError{
					Kind:       ErrUnauthorized,
					StatusCode: resp.StatusCode,
					Code:       "flow_unauthorized",
					Message:    "too many redirects during bootstrap",
				}
			}
			currentURL = *nextURL
			continue
		}

		bodyBytes, readErr := io.ReadAll(io.LimitReader(resp.Body, maxValidationBodyBytes+1))
		_ = resp.Body.Close()
		c.persistRotatedCookies(accountID, vaultKey, sess, origCookies, cookies, now)

		if readErr != nil {
			return bootstrapMeta{}, &APIError{
				Kind:    ErrUpstreamTransient,
				Code:    "flow_upstream_transient",
				Message: redactSecrets(readErr.Error(), secrets...),
			}
		}
		if resp.StatusCode >= 400 {
			return bootstrapMeta{}, classifyHTTPError(resp.StatusCode, bodyBytes, false, secrets...)
		}

		meta, parseErr := parseBootstrapHTML(string(bodyBytes))
		if parseErr != nil {
			return bootstrapMeta{}, &APIError{
				Kind:       ErrUnauthorized,
				StatusCode: resp.StatusCode,
				Code:       "flow_unauthorized",
				Message:    parseErr.Error(),
			}
		}
		c.setCachedBootstrap(accountID, sourcePath, meta)
		return meta, nil
	}

	return bootstrapMeta{}, &APIError{
		Kind:    ErrUnauthorized,
		Code:    "flow_unauthorized",
		Message: "too many redirects during bootstrap",
	}
}

// CallRPC 向 Flow batchexecute 端点发送单个 RPC 调用，返回解析后的响应载荷与是否已发出网络请求。
func (c *rpcClient) CallRPC(
	ctx context.Context,
	accountID string,
	baseURL *url.URL,
	vaultKey string,
	httpClient *http.Client,
	rpcID string,
	argument any,
	sourcePath string,
	userAgent string,
	extraSecrets ...string,
) (payload any, sent bool, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	normSourcePath := normalizeSourcePath(sourcePath)

	meta, err := c.fetchBootstrap(ctx, accountID, baseURL, vaultKey, httpClient, normSourcePath, userAgent, extraSecrets)
	if err != nil {
		return nil, false, err
	}

	argBytes, err := json.Marshal(argument)
	if err != nil {
		return nil, false, fmt.Errorf("flow: marshal rpc %s argument: %s", rpcID, redactSecrets(err.Error(), extraSecrets...))
	}
	freqEnvelope := [][][]any{{{rpcID, string(argBytes), nil, "generic"}}}
	freqBytes, err := json.Marshal(freqEnvelope)
	if err != nil {
		return nil, false, fmt.Errorf("flow: marshal rpc %s envelope: %s", rpcID, redactSecrets(err.Error(), extraSecrets...))
	}

	client := noRedirectClient(httpClient)
	basePath := strings.TrimRight(baseURL.Path, "/")

	for attempt := 0; attempt <= maxXSRFRetryAttempts; attempt++ {
		cookieHeader, sess, cookies, secrets, loadErr := c.loadAccountSession(ctx, accountID, vaultKey, "https://"+flowCookieHost+batchExecutePath, extraSecrets)
		if loadErr != nil {
			return nil, sent, loadErr
		}
		origCookies := slices.Clone(cookies)

		endpoint := *baseURL
		endpoint.Path = basePath + batchExecutePath
		q := url.Values{}
		q.Set("rpcids", rpcID)
		q.Set("source-path", normSourcePath)
		q.Set("bl", meta.bl)
		q.Set("f.sid", meta.sid)
		q.Set("hl", "en")
		q.Set("_reqid", strconv.Itoa(randomReqID()))
		q.Set("rt", "c")
		endpoint.RawQuery = q.Encode()
		endpoint.Fragment = ""

		form := url.Values{}
		form.Set("f.req", string(freqBytes))
		if meta.at != "" {
			form.Set("at", meta.at)
		}

		req, reqErr := http.NewRequestWithContext(ctx, http.MethodPost, endpoint.String(), strings.NewReader(form.Encode()))
		if reqErr != nil {
			return nil, sent, fmt.Errorf("flow: build rpc %s request: %s", rpcID, redactSecrets(reqErr.Error(), secrets...))
		}

		now := c.now()
		if cookieHeader != "" {
			req.Header.Set("Cookie", cookieHeader)
		}
		origin := baseURL.Scheme + "://" + baseURL.Host
		referer := *baseURL
		referer.Path = basePath + normSourcePath
		referer.RawQuery = ""
		referer.Fragment = ""

		req.Header.Set("Content-Type", "application/x-www-form-urlencoded;charset=UTF-8")
		req.Header.Set("Origin", origin)
		req.Header.Set("Referer", referer.String())
		req.Header.Set("X-Same-Domain", "1")
		req.Header.Set("User-Agent", chooseUserAgent(userAgent))

		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, sent, ctxErr
		}

		sent = true
		resp, doErr := client.Do(req)
		if doErr != nil {
			c.invalidateBootstrap(accountID, normSourcePath)
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, sent, fmt.Errorf("%w: %s", ctxErr, redactSecrets(doErr.Error(), secrets...))
			}
			return nil, sent, &APIError{
				Kind:    ErrUpstreamTransient,
				Code:    "flow_upstream_transient",
				Message: redactSecrets(doErr.Error(), secrets...),
				Sent:    true,
			}
		}

		if authErr := c.checkAuthResponse(accountID, sess, resp); authErr != nil {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
			_ = resp.Body.Close()
			c.invalidateBootstrap(accountID, normSourcePath)
			return nil, sent, &APIError{
				Kind:       ErrUnauthorized,
				Cause:      authErr,
				StatusCode: resp.StatusCode,
				Code:       "flow_unauthorized",
				Message:    redactSecrets(authErr.Error(), secrets...),
				Sent:       true,
			}
		}

		cookies = ApplySetCookies(cookies, resp.Cookies(), flowCookieHost, now)
		secrets = appendCookieSecrets(secrets, cookies)

		bodyBytes, readErr := io.ReadAll(io.LimitReader(resp.Body, maxBatchExecuteBytes+1))
		_ = resp.Body.Close()
		c.persistRotatedCookies(accountID, vaultKey, sess, origCookies, cookies, now)

		if readErr != nil {
			c.invalidateBootstrap(accountID, normSourcePath)
			return nil, sent, &APIError{
				Kind:    ErrUpstreamTransient,
				Code:    "flow_upstream_transient",
				Message: redactSecrets(readErr.Error(), secrets...),
				Sent:    true,
			}
		}
		if len(bodyBytes) > maxBatchExecuteBytes {
			c.invalidateBootstrap(accountID, normSourcePath)
			return nil, sent, &APIError{
				Kind:    ErrUpstreamTransient,
				Code:    "flow_upstream_transient",
				Message: fmt.Sprintf("batchexecute response exceeded %d bytes", maxBatchExecuteBytes),
				Sent:    true,
			}
		}
		if resp.StatusCode >= 300 && resp.StatusCode < 400 {
			c.invalidateBootstrap(accountID, normSourcePath)
			return nil, sent, &APIError{
				Kind:       ErrUnauthorized,
				StatusCode: resp.StatusCode,
				Code:       "flow_unauthorized",
				Message:    "batchexecute redirected to authentication",
				Sent:       true,
			}
		}
		if resp.StatusCode >= 400 {
			c.invalidateBootstrap(accountID, normSourcePath)
			return nil, sent, classifyHTTPError(resp.StatusCode, bodyBytes, true, secrets...)
		}

		frames, parseErr := parseBatchExecuteFrames(bodyBytes)
		if parseErr != nil {
			c.invalidateBootstrap(accountID, normSourcePath)
			return nil, sent, &APIError{
				Kind:    ErrUpstreamTransient,
				Code:    "flow_upstream_transient",
				Message: redactSecrets(parseErr.Error(), secrets...),
				Sent:    true,
			}
		}

		if newAT, hasXSRF := findXSRFRetryToken(frames); hasXSRF && attempt < maxXSRFRetryAttempts {
			meta.at = newAT
			c.setCachedBootstrap(accountID, normSourcePath, meta)
			continue
		}

		parsedPayload, rpcErr := extractBatchExecuteResult(rpcID, frames, secrets...)
		if rpcErr != nil {
			c.invalidateBootstrap(accountID, normSourcePath)
			return nil, sent, rpcErr
		}
		return parsedPayload, sent, nil
	}

	c.invalidateBootstrap(accountID, normSourcePath)
	return nil, sent, &APIError{
		Kind:    ErrUpstreamTransient,
		Code:    "flow_upstream_transient",
		Message: "xsrf retry exhausted",
		Sent:    sent,
	}
}

// CreateProject 通过 Flow jHPbke RPC 创建新项目并提取 UUID 项目编号。
func (c *rpcClient) CreateProject(
	ctx context.Context,
	accountID string,
	baseURL *url.URL,
	vaultKey string,
	httpClient *http.Client,
	extraSecrets ...string,
) (string, error) {
	arg := []any{"projects/*", []any{nil, []any{defaultProjectTitle}}, []any{nil, 22}}
	payload, _, err := c.CallRPC(ctx, accountID, baseURL, vaultKey, httpClient, rpcCreateProject, arg, "/projects", "", extraSecrets...)
	if err != nil {
		return "", err
	}
	projectID := findFirstUUID(payload, nil)
	if projectID == "" {
		return "", &APIError{
			Kind:    ErrUpstreamTransient,
			Code:    "flow_upstream_transient",
			Message: "create project response missing project UUID",
			Sent:    true,
		}
	}
	return projectID, nil
}

// GenerateImage 调用 ogiZ0b 执行文生图、图生图或单任务多图生成，并对缺少内联链接的媒体 UUID 调用 as29s 解析图片地址。
func (c *rpcClient) GenerateImage(
	ctx context.Context,
	accountID string,
	baseURL *url.URL,
	vaultKey string,
	httpClient *http.Client,
	projectID string,
	resolved ResolvedImageRequest,
	uploadedMediaIDs []string,
	captcha CaptchaSolution,
	extraSecrets ...string,
) ([]string, bool, error) {
	pairs, excludedUUIDs, sent, err := c.generateImagePairs(
		ctx, accountID, baseURL, vaultKey, httpClient, projectID, resolved, uploadedMediaIDs, captcha, extraSecrets...,
	)
	if err != nil {
		return nil, sent, err
	}
	secrets := append(slices.Clone(extraSecrets), captcha.Token)
	urls, err := c.resolveImagePairs(ctx, accountID, baseURL, vaultKey, httpClient, projectID, pairs, excludedUUIDs, captcha.UserAgent, sent, secrets...)
	return urls, sent, err
}

func (c *rpcClient) generateImagePairs(
	ctx context.Context,
	accountID string,
	baseURL *url.URL,
	vaultKey string,
	httpClient *http.Client,
	projectID string,
	resolved ResolvedImageRequest,
	uploadedMediaIDs []string,
	captcha CaptchaSolution,
	extraSecrets ...string,
) ([]mediaPair, map[string]struct{}, bool, error) {
	secrets := append(slices.Clone(extraSecrets), captcha.Token)

	sessionID := strings.ToUpper(uuid.NewString())
	clientContext := buildProjectContext(projectID, captcha.Token)

	var formattedRefs any
	if len(uploadedMediaIDs) > 0 {
		refs := make([]any, 0, len(uploadedMediaIDs))
		for _, id := range uploadedMediaIDs {
			if trimmed := strings.TrimSpace(id); trimmed != "" {
				refs = append(refs, []any{trimmed, nil, nil, nil, 1})
			}
		}
		if len(refs) > 0 {
			formattedRefs = refs
		}
	}

	var thinkingEnum any
	if formattedRefs != nil {
		thinkingEnum = 4
	}

	count := max(MinImageCount, resolved.ImageCount)
	excludedUUIDs := map[string]struct{}{
		strings.ToLower(strings.TrimSpace(projectID)): {},
		strings.ToLower(sessionID):                    {},
	}
	for _, upID := range uploadedMediaIDs {
		if trimmed := strings.ToLower(strings.TrimSpace(upID)); trimmed != "" {
			excludedUUIDs[trimmed] = struct{}{}
		}
	}

	requests := make([]any, 0, count)
	for i := 0; i < count; i++ {
		seed := randomPositiveInt31()
		requestUUID := strings.ToUpper(uuid.NewString())
		excludedUUIDs[strings.ToLower(requestUUID)] = struct{}{}

		reqItem := []any{
			nil,
			nil,
			formattedRefs,
			seed,
			resolved.AspectRatioEnum,
			resolved.UpstreamModel,
			nil,
			clientContext,
			[]any{[]any{[]any{resolved.Prompt}}},
			nil,
			nil,
			nil,
			sessionID,
			requestUUID,
		}
		if resolved.NativeResolution == 2 {
			reqItem = append(reqItem, thinkingEnum, nil, nil, 2)
		} else if thinkingEnum != nil {
			reqItem = append(reqItem, thinkingEnum)
		}
		requests = append(requests, reqItem)
	}

	argument := []any{nil, requests, count, clientContext, []any{sessionID}}
	sourcePath := "/project/" + projectID

	payload, sent, err := c.CallRPC(ctx, accountID, baseURL, vaultKey, httpClient, rpcGenerateImage, argument, sourcePath, captcha.UserAgent, secrets...)
	if err != nil {
		return nil, excludedUUIDs, sent, err
	}

	return extractGeneratedMediaPairs(payload, excludedUUIDs), excludedUUIDs, sent, nil
}

func (c *rpcClient) resolveImagePairs(
	ctx context.Context,
	accountID string,
	baseURL *url.URL,
	vaultKey string,
	httpClient *http.Client,
	projectID string,
	pairs []mediaPair,
	excludedUUIDs map[string]struct{},
	userAgent string,
	sent bool,
	extraSecrets ...string,
) ([]string, error) {
	var urls []string
	seenURLs := make(map[string]struct{})
	appendURL := func(u string) {
		if _, exists := seenURLs[u]; !exists {
			seenURLs[u] = struct{}{}
			urls = append(urls, u)
		}
	}

	for _, pair := range pairs {
		if pair.imageURL != "" {
			appendURL(pair.imageURL)
			continue
		}
		if pair.mediaID == "" {
			continue
		}
		resolvePath := "/project/" + projectID + "/edit/" + pair.mediaID
		resolvedPayload, _, resolveErr := c.CallRPC(ctx, accountID, baseURL, vaultKey, httpClient, rpcResolveMedia, []any{pair.mediaID}, resolvePath, userAgent, extraSecrets...)
		if resolveErr != nil {
			return nil, resolveErr
		}
		if resolvedURL := pickResolvedImageURL(resolvedPayload, pair.mediaID, excludedUUIDs); resolvedURL != "" {
			appendURL(resolvedURL)
		}
	}

	if len(urls) == 0 {
		return nil, &APIError{
			Kind:    ErrUpstreamTransient,
			Code:    "flow_upstream_transient",
			Message: "image generation returned no image URLs",
			Sent:    sent,
		}
	}
	return urls, nil
}

func (c *rpcClient) loadAccountSession(ctx context.Context, accountID, vaultKey, targetURL string, extraSecrets []string) (string, SessionRecord, []StoredCookie, []string, error) {
	if c.sessions != nil {
		header, sess, err := c.sessions.CookieHeaderForAccount(ctx, accountID, targetURL)
		if err != nil {
			if errors.Is(err, vault.ErrSecretNotFound) {
				return "", SessionRecord{}, nil, extraSecrets, fmt.Errorf("%w: %w", ErrSessionMissing, err)
			}
			if errors.Is(err, ErrSessionExpired) {
				return "", SessionRecord{}, nil, extraSecrets, &APIError{
					Kind:    ErrUnauthorized,
					Cause:   err,
					Code:    "flow_unauthorized",
					Message: redactSecrets(err.Error(), extraSecrets...),
				}
			}
			return "", SessionRecord{}, nil, extraSecrets, err
		}
		secrets := appendCookieSecrets(slices.Clone(extraSecrets), sess.Cookies)
		return header, sess, slices.Clone(sess.Cookies), secrets, nil
	}

	if c.vault == nil {
		return "", SessionRecord{}, nil, extraSecrets, ErrSessionMissing
	}
	sess, err := LoadSession(c.vault, accountID, vaultKey)
	if err != nil {
		return "", SessionRecord{}, nil, extraSecrets, fmt.Errorf("%w: %s", ErrSessionMissing, redactSecrets(err.Error(), extraSecrets...))
	}
	secrets := appendCookieSecrets(slices.Clone(extraSecrets), sess.Cookies)
	now := c.now()
	if err := ValidateRequiredCookies(sess.Cookies, now); err != nil {
		return "", SessionRecord{}, nil, secrets, &APIError{
			Kind:    ErrUnauthorized,
			Cause:   ErrSessionExpired,
			Code:    "flow_unauthorized",
			Message: redactSecrets(err.Error(), secrets...),
		}
	}
	return CookieHeaderForURL(sess.Cookies, targetURL, now), sess, slices.Clone(sess.Cookies), secrets, nil
}

func (c *rpcClient) checkAuthResponse(accountID string, sess SessionRecord, resp *http.Response) error {
	if c.sessions == nil {
		return nil
	}
	return c.sessions.CheckResponse(accountID, sess, resp)
}

func (c *rpcClient) persistRotatedCookies(accountID, vaultKey string, sess SessionRecord, before, after []StoredCookie, now time.Time) {
	if c.vault == nil || slices.Equal(before, after) {
		return
	}
	updated := sess
	updated.Cookies = slices.Clone(after)
	if updated.AccountID == "" {
		updated.AccountID = accountID
	}

	cleanKey := strings.TrimSpace(vaultKey)
	if updated.Email != "" {
		derivedKey, err := SessionVaultKey(updated.Email)
		if err == nil && (cleanKey == "" || cleanKey == derivedKey) {
			_, _ = SaveRotatedSession(c.vault, derivedKey, sess.UpdatedAt, updated, now)
			return
		}
	}
	if cleanKey == "" {
		return
	}
	_, _ = SaveRotatedSession(c.vault, cleanKey, sess.UpdatedAt, updated, now)
}

func noRedirectClient(base *http.Client) *http.Client {
	if base == nil {
		base = &http.Client{Timeout: DefaultValidationTimeout}
	}
	cloned := *base
	cloned.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return &cloned
}
