package kling

import (
	"context"
	"errors"
	"maps"
	"net/http"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/HuangYuChuh/difflo/internal/mcpclient"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

type Region string

const (
	RegionCN         Region = "cn"
	RegionGlobal     Region = "global"
	TokenPrefix             = "kling/oauth/"
	BindingPrefix           = "kling/binding/"
	PendingPrefix           = "kling/oauth_pending/"
	ReadScopes              = "generation.read account.credit.read"
	GenerationScopes        = ReadScopes + " generation.create"
	pluginPath              = "/mcp/plugin"
	legacyPath              = "/mcp"
)

type Client struct {
	scopes            string
	region            Region
	origin            string
	prefix            string
	binding           string
	extraMediaDomains []string
	cache             *capabilityCache
	store             vault.Vault
	auth              *mcpclient.OAuthClient
	mcp               *mcpclient.Client
	legacy            *mcpclient.Client
	uploadHTTP        *http.Client
}

func (c *Client) SetExtraMediaDomains(domains []string) *Client {
	c.extraMediaDomains = NormalizeMediaDomains(domains)
	return c
}

func (c *Client) SetCapabilityCache(cache *capabilityCache) *Client {
	c.cache = cache
	return c
}

func (c *Client) invalidateCache(account string) {
	if c != nil && c.cache != nil {
		c.cache.invalidateAccount(account)
	}
}

func (c *Client) Region() Region { return c.region }

// 元数据发现会请求返回的 issuer，在发出请求前也要校验区域。
type regionalTransport struct {
	origin string
	base   http.RoundTripper
	mu     sync.Mutex
	next   time.Time
}

func (t *regionalTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.User != nil || req.URL.Scheme+"://"+req.URL.Host != t.origin {
		return nil, errors.New("kling: refused a request outside the selected region")
	}
	if req.URL.Path == pluginPath || req.URL.Path == legacyPath {
		if err := t.wait(req.Context()); err != nil {
			return nil, err
		}
	}
	return t.base.RoundTrip(req)
}

// 每个账号的请求至少间隔 286 毫秒，握手和重试也计入频率。
func (t *regionalTransport) wait(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		t.mu.Lock()
		delay := time.Until(t.next)
		if delay <= 0 {
			t.next = time.Now().Add(286 * time.Millisecond)
			t.mu.Unlock()
			return nil
		}
		t.mu.Unlock()
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (r Region) origin() (string, error) {
	switch r {
	case RegionCN:
		return "https://klingai.com", nil
	case RegionGlobal:
		return "https://kling.ai", nil
	default:
		return "", errors.New("kling: region must be cn or global")
	}
}

// 每个区域使用独立凭据和代理设置，禁止把授权请求重定向到其他主机。
func New(region Region, store vault.Vault, bypassProxy *bool) (*Client, error) {
	return newClient(region, store, bypassProxy, ReadScopes)
}

func NewGenerationClient(region Region, store vault.Vault, bypassProxy *bool) (*Client, error) {
	if !region.GenerationReady() {
		return nil, errors.New("kling: regional media hosts are not verified, only read access is available")
	}
	return newClient(region, store, bypassProxy, GenerationScopes)
}

// BypassProxy 使同一区域的授权、上传和成品下载使用一致的代理策略。
func (r Region) BypassProxy(override *bool) bool {
	if override != nil {
		return *override
	}
	return r == RegionCN
}

func newClient(region Region, store vault.Vault, bypassProxy *bool, scopes string) (*Client, error) {
	return newClientWithBaseTransport(region, store, bypassProxy, scopes, nil)
}

func newClientWithBaseTransport(region Region, store vault.Vault, bypassProxy *bool, scopes string, base http.RoundTripper) (*Client, error) {
	origin, err := region.origin()
	if err != nil {
		return nil, err
	}
	direct := region.BypassProxy(bypassProxy)
	var client *http.Client
	if base != nil {
		client = &http.Client{Timeout: 30 * time.Second, Transport: base}
	} else {
		client = mcpclient.NewHTTPClient(30*time.Second, direct)
	}
	return newClientWithOrigin(region, origin, store, direct, client, scopes)
}

// NewClientForTest constructs a Kling client targeting a local loopback mock origin for integration tests.
func NewClientForTest(region Region, origin string, store vault.Vault, httpClient *http.Client, allowGeneration bool) (*Client, error) {
	if httpClient == nil {
		httpClient = http.DefaultClient
	}
	scopes := ReadScopes
	if allowGeneration {
		scopes = GenerationScopes
	}
	return newClientWithOrigin(region, strings.TrimRight(origin, "/"), store, true, httpClient, scopes)
}

func newClientWithOrigin(region Region, origin string, store vault.Vault, direct bool, client *http.Client, scopes string) (*Client, error) {
	if store == nil {
		return nil, mcpclient.ErrMissingVault
	}
	baseTransport := client.Transport
	if baseTransport == nil {
		baseTransport = http.DefaultTransport
	}
	scopedClient := *client
	scopedClient.Transport = &regionalTransport{origin: origin, base: baseTransport}
	scopedClient.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	client = &scopedClient
	prefix := TokenPrefix + string(region) + "/"
	layout := mcpclient.PrefixKeyLayout(prefix, PendingPrefix+string(region)+"/")
	read := map[string]struct{}{
		"who_am_i":                     {},
		"query_membership_and_credits": {},
		"query_tasks":                  {},
		ToolElementList:                {},
		ToolElementGet:                 {},
		ToolMotionLibraryList:          {},
		ToolVoiceList:                  {},
	}
	allowed := read
	if scopes == GenerationScopes && region.GenerationReady() {
		allowed = maps.Clone(read)
		allowed["file_upload"] = struct{}{}
		allowed[finalTool] = struct{}{}
		for tool := range generationKinds {
			allowed[tool] = struct{}{}
		}
		for _, tool := range mutatingExtendedTools {
			allowed[tool] = struct{}{}
		}
	}
	// 两个资源共享限流和工具权限，MCP 会话分别维护。
	remote := func(path string) *mcpclient.Client {
		return mcpclient.NewClient(mcpclient.ClientConfig{
			Endpoint: origin + path, HTTPClient: client, HandshakeMode: mcpclient.HandshakeLazyInitialize,
			AllowedTools: allowed, IdempotentTools: read,
		})
	}
	var uploadClient *http.Client
	if direct {
		uploadClient = mcpclient.NewDirectSafeMediaHTTPClient(
			2*time.Minute,
			func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		)
	} else {
		uploadClient = mcpclient.NewSafeMediaHTTPClient(
			2*time.Minute,
			nil,
			func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		)
	}
	return &Client{
		uploadHTTP: uploadClient,
		scopes:     scopes,
		region:     region,
		origin:     origin,
		prefix:     prefix,
		store:      store,
		auth: mcpclient.NewOAuthClient(mcpclient.OAuthConfig{
			HTTPClient: client, Vault: store, KeyLayout: layout, DefaultScopes: scopes,
		}),
		mcp:    remote(pluginPath),
		legacy: remote(legacyPath),
	}, nil
}

// 仅接受本区域的原始授权资源。请求失败时不能换地址重发。
func (c *Client) remote(resource string) (*mcpclient.Client, error) {
	switch resource {
	case c.mcp.Endpoint():
		return c.mcp, nil
	case c.legacy.Endpoint():
		return c.legacy, nil
	default:
		return nil, errors.New("kling: unexpected OAuth resource for this region")
	}
}

func (r Region) ValidateAccount(account string) error {
	if _, err := r.origin(); err != nil {
		return err
	}
	return validateAccount(account)
}

func validateAccount(account string) error {
	if account == "" || strings.TrimSpace(account) != account || strings.ContainsAny(account, "/\\") ||
		strings.IndexFunc(account, unicode.IsControl) >= 0 {
		return errors.New("kling: invalid account")
	}
	return nil
}
