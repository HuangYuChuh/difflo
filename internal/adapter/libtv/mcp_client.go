package libtv

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/HuangYuChuh/difflo/internal/mcpclient"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

const (
	// MCPProtocolVersion 是 LibTV Streamable HTTP MCP 协议版本。
	MCPProtocolVersion = mcpclient.MCPProtocolVersion
)

var (
	// ErrToolNotAllowed 表示调用了不在安全白名单内的 MCP 工具。
	ErrToolNotAllowed = mcpclient.ErrToolNotAllowed
	// ErrInvalidMCPResponse 表示上游返回的 JSON-RPC 2.0 或 SSE 响应格式非法。
	ErrInvalidMCPResponse = mcpclient.ErrInvalidMCPResponse
)

// AllowedTools 定义 LibTV 官方 Remote MCP 允许调用的工具安全白名单。
var AllowedTools = map[string]struct{}{
	"doctor":          {},
	"get_model":       {},
	"list_projects":   {},
	"create_project":  {},
	"upload_ticket":   {},
	"upload_complete": {},
	"upload_media":    {},
	"create_node":     {},
	"task_status":     {},
	"read_node":       {},
	"task_cancel":     {},
}

// IsAllowedTool 判断 MCP 工具名是否属于安全白名单。
func IsAllowedTool(toolName string) bool {
	_, ok := AllowedTools[strings.TrimSpace(toolName)]
	return ok
}

// RPCError 表示 JSON-RPC 2.0 错误或 MCP 工具执行返回的业务错误。
type RPCError = mcpclient.RPCError

// MCPClient 包装共享 mcpclient.Client，默认保持 HandshakeNone 零额外请求语义。
type MCPClient struct {
	inner *mcpclient.Client
}

// NewMCPClient 创建 Streamable HTTP MCP 客户端。
func NewMCPClient(endpoint string, httpClient *http.Client) *MCPClient {
	if httpClient == nil {
		httpClient = newDefaultHTTPClient(60 * time.Second)
	}
	return &MCPClient{
		inner: mcpclient.NewClient(mcpclient.ClientConfig{
			Endpoint:      endpoint,
			HTTPClient:    httpClient,
			HandshakeMode: mcpclient.HandshakeNone,
			AllowedTools:  AllowedTools,
		}),
	}
}

// Endpoint 返回客户端绑定的 Remote HTTP MCP 端点 URL。
func (c *MCPClient) Endpoint() string {
	return c.inner.Endpoint()
}

// CallTool 在严格校验工具白名单后发起 tools/call，并自动解析 JSON 或 SSE 响应。
func (c *MCPClient) CallTool(
	ctx context.Context,
	accountID string,
	accessToken vault.SecretString,
	toolName string,
	args map[string]any,
) (json.RawMessage, error) {
	return c.inner.CallTool(ctx, accountID, accessToken, toolName, args)
}
