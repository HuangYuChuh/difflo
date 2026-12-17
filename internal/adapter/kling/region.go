package kling

import (
	"errors"
	"net/http"
	"strings"
	"time"
	"unicode"

	"github.com/HuangYuChuh/difflo/internal/mcpclient"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

type Region string

const (
	RegionCN      Region = "cn"
	RegionGlobal  Region = "global"
	TokenPrefix          = "kling/oauth/"
	PendingPrefix        = "kling/oauth_pending/"
	ReadScopes           = "generation.read account.credit.read"
)

type Client struct {
	region Region
	origin string
	prefix string
	store  vault.Vault
	auth   *mcpclient.OAuthClient
	mcp    *mcpclient.Client
}

// 元数据发现会请求返回的 issuer，在发出请求前也要校验区域。
type regionalTransport struct {
	origin string
	base   http.RoundTripper
}

func (t regionalTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.User != nil || req.URL.Scheme+"://"+req.URL.Host != t.origin {
		return nil, errors.New("kling: refused a request outside the selected region")
	}
	return t.base.RoundTrip(req)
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
	origin, err := region.origin()
	if err != nil {
		return nil, err
	}
	if store == nil {
		return nil, mcpclient.ErrMissingVault
	}
	direct := region == RegionCN
	if bypassProxy != nil {
		direct = *bypassProxy
	}
	client := mcpclient.NewHTTPClient(30*time.Second, direct)
	client.Transport = regionalTransport{origin: origin, base: client.Transport}
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	prefix := TokenPrefix + string(region) + "/"
	layout := mcpclient.PrefixKeyLayout(prefix, PendingPrefix+string(region)+"/")
	allowed := map[string]struct{}{"who_am_i": {}, "query_membership_and_credits": {}}
	return &Client{
		region: region,
		origin: origin,
		prefix: prefix,
		store:  store,
		auth: mcpclient.NewOAuthClient(mcpclient.OAuthConfig{
			HTTPClient: client, Vault: store, KeyLayout: layout, DefaultScopes: ReadScopes,
		}),
		mcp: mcpclient.NewClient(mcpclient.ClientConfig{
			Endpoint: origin + "/mcp", HTTPClient: client, HandshakeMode: mcpclient.HandshakeLazyInitialize,
			AllowedTools: allowed, IdempotentTools: allowed,
		}),
	}, nil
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
