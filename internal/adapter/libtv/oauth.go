package libtv

import (
	"net/http"
	"strings"
	"time"

	"github.com/HuangYuChuh/difflo/internal/mcpclient"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

const (
	// DefaultScopes 是 LibTV 官方 Remote MCP OAuth 2.1 授权所需的最小权限集。
	DefaultScopes = "libtv:account:read libtv:project:read libtv:project:write libtv:media:write libtv:task:write libtv:export:write"

	vaultKeyPrefix   = "libtv/oauth/"
	pendingKeyPrefix = "libtv/oauth_pending/"
)

var (
	ErrMissingVault      = mcpclient.ErrMissingVault
	ErrTokenMissing      = mcpclient.ErrTokenMissing
	ErrTokenExpired      = mcpclient.ErrTokenExpired
	ErrInvalidOAuthInput = mcpclient.ErrInvalidOAuthInput
)

// ProtectedResourceMetadata 描述 RFC 9728 /.well-known/oauth-protected-resource 元数据。
type ProtectedResourceMetadata = mcpclient.ProtectedResourceMetadata

// AuthServerMetadata 描述 RFC 8414 /.well-known/oauth-authorization-server 元数据。
type AuthServerMetadata = mcpclient.AuthServerMetadata

// DCRRequest 描述 OAuth 2.0 Dynamic Client Registration (RFC 7591) 请求载荷。
type DCRRequest = mcpclient.DCRRequest

// DCRResponse 描述动态客户端注册响应，ClientSecret 受 SecretString 脱敏保护。
type DCRResponse = mcpclient.DCRResponse

// PKCEPair 保存 PKCE S256 校验对；Verifier 在日志与序列化中自动脱敏。
type PKCEPair = mcpclient.PKCEPair

// TokenBundle 保存单个账号的 OAuth 2.1 凭据包。
type TokenBundle = mcpclient.TokenBundle

// OAuthClient 复用共享 mcpclient.OAuthClient，并绑定 libtv/oauth/<accountID> AAD 键空间。
type OAuthClient = mcpclient.OAuthClient

// NewOAuthClient 创建绑定 LibTV 凭据键空间的 OAuth 2.1 客户端。
func NewOAuthClient(v vault.Vault, httpClient *http.Client, clock func() time.Time) *OAuthClient {
	if httpClient == nil {
		httpClient = newDefaultHTTPClient(30 * time.Second)
	}
	return mcpclient.NewOAuthClient(mcpclient.OAuthConfig{
		Vault:         v,
		HTTPClient:    httpClient,
		Clock:         clock,
		DefaultScopes: DefaultScopes,
		KeyLayout:     oauthKeyLayout(),
	})
}

// GeneratePKCEPair 生成符合 RFC 7636 的 S256 PKCE code_verifier 与 code_challenge。
func GeneratePKCEPair() (PKCEPair, error) {
	return mcpclient.GeneratePKCEPair()
}

// BuildAuthorizeURL 根据发现的授权元数据与 PKCE 参数构造 OAuth 2.1 授权跳转地址。
func BuildAuthorizeURL(
	meta AuthServerMetadata,
	clientID string,
	redirectURI string,
	state string,
	scope string,
	pkce PKCEPair,
) (string, error) {
	if strings.TrimSpace(scope) == "" {
		scope = DefaultScopes
	}
	return mcpclient.BuildAuthorizeURL(meta, clientID, redirectURI, state, scope, pkce)
}

func validateAuthServerMetadata(meta AuthServerMetadata, requireHTTPS bool, expectedIssuer string) error {
	return mcpclient.ValidateAuthServerMetadata(meta, requireHTTPS, expectedIssuer)
}
