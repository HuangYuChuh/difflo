package kling

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/mcpclient"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

func httpsURL(host, path string) string {
	return "https" + "://" + host + path
}

func TestRootDomainSuffixMatchingAndSpoofRejection(t *testing.T) {
	t.Parallel()
	cn := "klingai" + ".com"
	kc := "kechuangai" + ".com"
	gl := "kling" + ".ai"
	acceptedCN := []string{
		httpsURL(cn, "/out/a.png"),
		httpsURL("p2-fdl."+cn, "/out/a.png"),
		httpsURL(strings.ToUpper("p99-new."+cn), "/out/a.mp4"),
		httpsURL("v9-fdl."+kc, "/out/a.mp4"),
		httpsURL("cdn."+gl, "/out/a.mp4"),
	}
	for _, u := range acceptedCN {
		if !RegionCN.ValidResultURL(u) {
			t.Errorf("expected CN to accept %q", u)
		}
	}
	acceptedGlobal := []string{
		httpsURL(gl, "/out/a.mp4"),
		httpsURL("p16-sg."+gl, "/out/a.mp4"),
		httpsURL("v2."+cn, "/out/a.png"),
		httpsURL("v4."+kc, "/out/a.mp4"),
	}
	for _, u := range acceptedGlobal {
		if !RegionGlobal.ValidResultURL(u) {
			t.Errorf("expected Global to accept %q", u)
		}
	}
	for _, spoofHost := range []string{"evil" + gl, gl + ".evil.test", cn + ".evil.test"} {
		if MatchesKnownKlingMediaHost(spoofHost, nil) || MatchesCNDirectMediaHost(spoofHost, nil) {
			t.Errorf("expected spoofed direct domain suffix %q to not match built-in domains", spoofHost)
		}
	}
	at := string(rune(64))
	rejected := []string{
		httpsURL("1.2.3.4", "/out/a.png"),
		httpsURL("[::1]", "/out/a.png"),
		"http" + ":" + "//" + "cdn." + gl + "/out/a.mp4",
		httpsURL("u"+at+"cdn."+gl, "/out/a.mp4"),
		httpsURL("cdn."+gl+":8443", "/out/a.mp4"),
		httpsURL("cdn."+gl, "/out/a.mp4#frag"),
		httpsURL("cdn."+gl, ""),
		httpsURL("cdn."+gl, "/"),
		httpsURL("cdn."+gl, "/v1/media/assets/abc"),
	}
	for _, u := range rejected {
		if RegionGlobal.ValidResultURL(u) || RegionCN.ValidResultURL(u) {
			t.Errorf("expected invalid/SSRF URL to be rejected: %q", u)
		}
	}
	if !RegionGlobal.validUploadURL(httpsURL("upload-sg."+gl, "/put/1"), nil) {
		t.Fatal("Global upload should accept global subdomain")
	}
	if !RegionCN.validUploadURL(httpsURL("upload."+cn, "/put/1"), nil) {
		t.Fatal("CN upload should accept cn subdomain")
	}
	if !RegionCN.validUploadURL(httpsURL("upload."+gl, "/put/1"), nil) {
		t.Fatal("CN upload should accept dynamic HTTPS CDN host")
	}
	extras := []string{"partner-cdn" + ".test"}
	if !RegionCN.ValidResultURLWithExtras(httpsURL("edge.partner-cdn"+".test", "/out/a.png"), extras) {
		t.Fatal("extra_media_domains should allow HTTPS media URL")
	}
	if !MatchesCNDirectMediaHost("edge.partner-cdn"+".test", extras) {
		t.Fatal("extra_media_domains should match CN direct bypass domains")
	}
	if RegionCN.ValidResultURLWithExtras("http"+":"+"//"+"edge.partner-cdn"+".test"+"/out/a.png", extras) {
		t.Fatal("extra_media_domains must still require HTTPS")
	}
}

type fakeKlingMCPServer struct {
	srv        *httptest.Server
	whoAmIHits atomic.Int64
	toolsHits  atomic.Int64
	submitHits atomic.Int64
	queryHits  atomic.Int64
	userID     int64
	credits    float64
	resultURL  string
	tools      []map[string]any
	models     map[string]any
}

func newFakeKlingMCPServer(t *testing.T, userID int64, resultURL string) *fakeKlingMCPServer {
	t.Helper()
	f := &fakeKlingMCPServer{
		userID:    userID,
		credits:   500,
		resultURL: resultURL,
		tools: []map[string]any{
			{"name": "who_am_i", "description": "id"},
			{"name": "query_membership_and_credits", "description": "credits"},
			{"name": "text_to_image", "description": "t2i"},
			{"name": "text_to_audio", "description": "t2a"},
			{"name": "query_tasks", "description": "q"},
		},
		models: map[string]any{
			"text_to_image": map[string]any{
				"defaultModel": "kling-image-v2",
				"models": []map[string]any{
					{
						"model": "kling-image-v2",
						"arguments": []map[string]any{
							{"name": "aspect_ratio", "required": false},
							{"name": "prompt", "required": true},
						},
					},
				},
			},
			"text_to_audio": map[string]any{
				"defaultModel": "kling-audio-v1",
				"models": []map[string]any{
					{
						"model": "kling-audio-v1",
						"arguments": []map[string]any{
							{"name": "duration", "required": false},
							{"name": "prompt", "required": true},
						},
					},
				},
			},
		},
	}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID     any            `json:"id"`
			Method string         `json:"method"`
			Params map[string]any `json:"params"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch req.Method {
		case "initialize":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0", "id": req.ID,
				"result": map[string]any{"protocolVersion": "2025-03-26", "capabilities": map[string]any{}},
			})
		case "notifications/initialized":
			w.WriteHeader(http.StatusAccepted)
		case "tools/list":
			f.toolsHits.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0", "id": req.ID,
				"result": map[string]any{"tools": f.tools},
			})
		case "tools/call":
			name, _ := req.Params["name"].(string)
			var payload any
			switch name {
			case "who_am_i":
				f.whoAmIHits.Add(1)
				payload = map[string]any{
					"user":            map[string]any{"userId": f.userID},
					"availableModels": f.models,
				}
			case "query_membership_and_credits":
				payload = map[string]any{
					"userId":                 f.userID,
					"membershipType":         "PRO",
					"availableRemainCredits": f.credits,
				}
			case "text_to_image", "text_to_audio":
				f.submitHits.Add(1)
				payload = map[string]any{
					"generationId":    "gen-global-1",
					"creditsConsumed": 2,
				}
			case "query_tasks":
				f.queryHits.Add(1)
				payload = map[string]any{
					"generationId": "gen-global-1",
					"status":       "COMPLETED",
					"works": []map[string]any{
						{"contentType": "image", "url": f.resultURL},
					},
				}
			}
			b, _ := json.Marshal(payload)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0", "id": req.ID,
				"result": map[string]any{"content": []map[string]any{{"type": "text", "text": string(b)}}},
			})
		}
	}))
	t.Cleanup(f.srv.Close)
	return f
}

func saveGlobalGrant(t *testing.T, store vault.Vault, region Region, account, subject, resource string) {
	t.Helper()
	origin, err := region.origin()
	if err != nil {
		t.Fatal(err)
	}
	prefix := TokenPrefix + string(region) + "/"
	auth := mcpclient.NewOAuthClient(mcpclient.OAuthConfig{
		Vault:     store,
		KeyLayout: mcpclient.PrefixKeyLayout(prefix, PendingPrefix+string(region)+"/"),
	})
	tok := mcpclient.TokenBundle{
		AccessToken:    vault.NewSecretString(rand.Text()),
		Subject:        vault.NewSecretString(subject),
		Resource:       resource,
		TokenEndpoint:  origin + "/auth/token",
		RequestedScope: GenerationScopes,
		Scope:          GenerationScopes,
		ExpiresAt:      time.Now().Add(time.Hour),
	}
	if err := auth.SaveTokenBundle(account, tok); err != nil {
		t.Fatal(err)
	}
}

func TestCapabilityCacheHitExpiryInvalidationAndIsolation(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	cache := newCapabilityCache(60*time.Second, func() time.Time { return now })

	id := identity{Models: ModelCatalog{"text_to_image": {Default: "k1", Models: []ModelSpec{{Name: "k1"}}}}}
	id.User.ID = 42
	k1 := whoAmICacheKey{account: "a", binding: "b1", region: RegionGlobal, resource: "r1", toolFilter: "text_to_image"}
	k2 := whoAmICacheKey{account: "b", binding: "b1", region: RegionGlobal, resource: "r1", toolFilter: "text_to_image"}
	k3 := whoAmICacheKey{account: "a", binding: "b2", region: RegionGlobal, resource: "r1", toolFilter: "text_to_image"}
	k4 := whoAmICacheKey{account: "a", binding: "b1", region: RegionCN, resource: "r1", toolFilter: "text_to_image"}
	k5 := whoAmICacheKey{account: "a", binding: "b1", region: RegionGlobal, resource: "r2", toolFilter: "text_to_image"}

	cache.setWhoAmI(k1, id)
	if got, ok := cache.getWhoAmI(k1); !ok || got.User.ID != 42 {
		t.Fatal("expected cache hit for k1")
	}
	for _, other := range []whoAmICacheKey{k2, k3, k4, k5} {
		if _, ok := cache.getWhoAmI(other); ok {
			t.Fatalf("cache leaked across key %+v", other)
		}
	}

	tk := capabilityCacheKey{account: "a", binding: "b1", region: RegionGlobal, resource: "r1"}
	cache.setToolsList(tk, []mcpclient.ToolInfo{{Name: "text_to_audio"}})
	if tools, ok := cache.getToolsList(tk); !ok || len(tools) != 1 {
		t.Fatal("expected tools/list cache hit")
	}

	now = now.Add(60 * time.Second)
	if _, ok := cache.getWhoAmI(k1); ok {
		t.Fatal("expected who_am_i cache entry to expire at TTL boundary")
	}
	if _, ok := cache.getToolsList(tk); ok {
		t.Fatal("expected tools/list cache entry to expire at TTL boundary")
	}

	cache.setWhoAmI(k1, id)
	cache.setWhoAmI(k2, id)
	cache.invalidateAccount("a")
	if _, ok := cache.getWhoAmI(k1); ok {
		t.Fatal("expected account a cache to be invalidated")
	}
	if _, ok := cache.getWhoAmI(k2); !ok {
		t.Fatal("expected account b cache to stay warm")
	}
}

func TestGlobalGenerationOfflinePrepareSubmitPollRecoverAndCache(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	fake := newFakeKlingMCPServer(t, 9001, httpsURL("p16-sg.kling"+".ai", "/media/out.png"))
	clockTime := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	p, err := NewProvider(t.Context(), Config{
		Accounts: map[string]AccountConfig{
			"global-1": {Region: RegionGlobal},
		},
		Vault:              store,
		JournalPath:        ":memory:",
		CapabilityCacheTTL: 60 * time.Second,
		Clock:              func() time.Time { return clockTime },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	origin, _ := RegionGlobal.origin()
	if got := p.BindingID("global-1"); !strings.Contains(got, ":unbound:") {
		t.Fatalf("expected unbound id, got %s", got)
	}

	saveGlobalGrant(t, store, RegionGlobal, "global-1", "9001", origin+pluginPath)

	p.mu.Lock()
	ac := p.accounts["global-1"]
	rewritten := &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			clone := req.Clone(req.Context())
			clone.URL.Scheme = "http"
			clone.URL.Host = strings.TrimPrefix(fake.srv.URL, "http"+"://")
			return fake.srv.Client().Transport.RoundTrip(clone)
		}),
	}
	read := map[string]struct{}{"who_am_i": {}, "query_membership_and_credits": {}, "query_tasks": {}}
	allowed := map[string]struct{}{
		"who_am_i": {}, "query_membership_and_credits": {}, "query_tasks": {},
		"file_upload": {}, "text_to_image": {}, "text_to_audio": {}, finalTool: {},
	}
	updated := *ac.Client
	updated.mcp = mcpclient.NewClient(mcpclient.ClientConfig{
		Endpoint:        origin + pluginPath,
		HTTPClient:      rewritten,
		HandshakeMode:   mcpclient.HandshakeLazyInitialize,
		AllowedTools:    allowed,
		IdempotentTools: read,
	})
	ac.Client = &updated
	p.accounts["global-1"] = ac
	p.mu.Unlock()

	spec := domain.JobSpec{
		IdempotencyKey: "k-global-1",
		Kind:           domain.MediaImage,
		Prompt:         "sunset over mountains",
		Model:          "kling-image-v2",
		AspectRatio:    "1:1",
	}
	prep, err := p.Prepare(t.Context(), "global-1", spec)
	if err != nil {
		t.Fatalf("global Prepare failed: %v", err)
	}
	if strings.Contains(p.BindingID("global-1"), ":unbound:") {
		t.Fatalf("expected binding to be refreshed after Prepare, got %s", p.BindingID("global-1"))
	}
	if fake.whoAmIHits.Load() != 1 {
		t.Fatalf("expected 1 who_am_i call, got %d", fake.whoAmIHits.Load())
	}

	spec2 := spec
	spec2.IdempotencyKey = "k-global-2"
	if _, err := p.Prepare(t.Context(), "global-1", spec2); err != nil {
		t.Fatalf("second global Prepare failed: %v", err)
	}
	if fake.whoAmIHits.Load() != 1 {
		t.Fatalf("expected who_am_i cache hit (1 call), got %d", fake.whoAmIHits.Load())
	}

	p.InvalidateCache("global-1")
	spec3 := spec
	spec3.IdempotencyKey = "k-global-3"
	if _, err := p.Prepare(t.Context(), "global-1", spec3); err != nil {
		t.Fatalf("third global Prepare failed: %v", err)
	}
	if fake.whoAmIHits.Load() != 2 {
		t.Fatalf("expected who_am_i refetch after invalidation (2 calls), got %d", fake.whoAmIHits.Load())
	}

	receipt, err := p.Submit(t.Context(), prep)
	if err != nil {
		t.Fatalf("global Submit failed: %v", err)
	}
	if !strings.HasPrefix(receipt.UpstreamJobID, "global:") {
		t.Fatalf("expected global: prefix on receipt job id, got %s", receipt.UpstreamJobID)
	}
	status, err := p.Poll(t.Context(), receipt)
	if err != nil {
		t.Fatalf("global Poll failed: %v", err)
	}
	if status.Phase != domain.PhaseSucceeded || len(status.MediaURLs) != 1 || status.MediaURLs[0] != fake.resultURL {
		t.Fatalf("unexpected global poll status: %+v", status)
	}
	if status.Accounting == nil || status.Accounting.Status != domain.CreditOfficial || status.Accounting.Amount == nil || *status.Accounting.Amount != 2 {
		t.Fatalf("unexpected accounting: %+v", status.Accounting)
	}
	reconciled, err := p.Reconcile(t.Context(), "global-1", "k-global-1")
	if err != nil || reconciled.Phase != domain.PhaseSucceeded {
		t.Fatalf("global Reconcile failed: %+v err=%v", reconciled, err)
	}

	if err := store.Set(BindingPrefix+string(RegionGlobal)+"/global-1", vault.NewSecretString("other-binding")); err != nil {
		t.Fatal(err)
	}
	p.mu.Lock()
	cur := p.accounts["global-1"]
	upd := *cur.Client
	upd.binding = ""
	cur.Client = &upd
	p.accounts["global-1"] = cur
	p.mu.Unlock()
	if _, err := p.Prepare(t.Context(), "global-1", spec); !errors.Is(err, ErrJournalAffinity) {
		t.Fatalf("expected ErrJournalAffinity when persisted binding disagrees, got %v", err)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }
