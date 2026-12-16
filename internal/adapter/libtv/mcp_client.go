package libtv

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/HuangYuChuh/difflo/internal/vault"
)

const (
	// MCPProtocolVersion 是 LibTV Streamable HTTP MCP 协议版本。
	MCPProtocolVersion = "2025-03-26"

	maxMCPResponseBytes = 8 << 20
)

var (
	// ErrToolNotAllowed 表示调用了不在安全白名单内的 MCP 工具。
	ErrToolNotAllowed = errors.New("libtv mcp: tool is not in security whitelist")
	// ErrInvalidMCPResponse 表示上游返回的 JSON-RPC 2.0 或 SSE 响应格式非法。
	ErrInvalidMCPResponse = errors.New("libtv mcp: invalid json-rpc response")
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
type RPCError struct {
	Code    int
	Message string
	IsTool  bool
}

func (e *RPCError) Error() string {
	msg := vault.Redact(strings.TrimSpace(e.Message))
	if msg == "" {
		msg = "unknown rpc error"
	}
	if e.IsTool {
		return fmt.Sprintf("libtv mcp tool error: %s", msg)
	}
	return fmt.Sprintf("libtv mcp rpc error (%d): %s", e.Code, msg)
}

type jsonRPCRequest struct {
	JSONRPC string         `json:"jsonrpc"`
	ID      int64          `json:"id"`
	Method  string         `json:"method"`
	Params  map[string]any `json:"params,omitempty"`
}

type jsonRPCResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *struct {
		Code    int             `json:"code"`
		Message string          `json:"message"`
		Data    json.RawMessage `json:"data,omitempty"`
	} `json:"error,omitempty"`
}

type mcpToolCallResult struct {
	Content []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	} `json:"content"`
	StructuredContent json.RawMessage `json:"structuredContent,omitempty"`
	IsError           bool            `json:"isError,omitempty"`
}

// MCPClient 实现支持 application/json 与 text/event-stream 的 Streamable HTTP MCP 客户端。
type MCPClient struct {
	endpoint   string
	httpClient *http.Client
	nextID     atomic.Int64

	sessionMu sync.RWMutex
	sessions  map[string]string
}

// NewMCPClient 创建 Streamable HTTP MCP 客户端。
func NewMCPClient(endpoint string, httpClient *http.Client) *MCPClient {
	if httpClient == nil {
		httpClient = newDefaultHTTPClient(60 * time.Second)
	}
	return &MCPClient{
		endpoint:   strings.TrimSpace(endpoint),
		httpClient: httpClient,
		sessions:   make(map[string]string),
	}
}

// Endpoint 返回客户端绑定的 Remote HTTP MCP 端点 URL。
func (c *MCPClient) Endpoint() string {
	return c.endpoint
}

// CallTool 在严格校验工具白名单后发起 tools/call，并自动解析 JSON 或 SSE 响应。
func (c *MCPClient) CallTool(
	ctx context.Context,
	accountID string,
	accessToken vault.SecretString,
	toolName string,
	args map[string]any,
) (json.RawMessage, error) {
	cleanTool := strings.TrimSpace(toolName)
	if !IsAllowedTool(cleanTool) {
		return nil, fmt.Errorf("%w: %q", ErrToolNotAllowed, cleanTool)
	}
	if c.endpoint == "" {
		return nil, fmt.Errorf("%w: mcp endpoint is empty", ErrInvalidMCPResponse)
	}

	reqID := c.nextID.Add(1)
	if args == nil {
		args = map[string]any{}
	}
	payload := jsonRPCRequest{
		JSONRPC: "2.0",
		ID:      reqID,
		Method:  "tools/call",
		Params: map[string]any{
			"name":      cleanTool,
			"arguments": args,
		},
	}

	rawReq, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("libtv mcp: encode request: %s", vault.Redact(err.Error()))
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(rawReq))
	if err != nil {
		return nil, fmt.Errorf("libtv mcp: build request: %s", vault.Redact(err.Error()))
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("MCP-Protocol-Version", MCPProtocolVersion)
	if !accessToken.IsEmpty() {
		req.Header.Set("Authorization", "Bearer "+accessToken.Expose())
	}
	if sid := c.getSessionID(accountID); sid != "" {
		req.Header.Set("Mcp-Session-Id", sid)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("libtv mcp: call %s failed: %s", cleanTool, vault.Redact(err.Error()))
	}
	defer resp.Body.Close()

	if sid := strings.TrimSpace(resp.Header.Get("Mcp-Session-Id")); sid != "" {
		c.setSessionID(accountID, sid)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxMCPResponseBytes))
	if err != nil {
		return nil, fmt.Errorf("libtv mcp: read %s response: %s", cleanTool, vault.Redact(err.Error()))
	}
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusNotFound {
		c.clearSessionID(accountID)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf(
			"libtv mcp: %s returned http %d: %s",
			cleanTool, resp.StatusCode, vault.Redact(string(body)),
		)
	}

	mediaType, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	var rpcResp jsonRPCResponse
	switch strings.ToLower(mediaType) {
	case "text/event-stream":
		rpcResp, err = parseSSEResponse(body, reqID)
	case "", "application/json":
		rpcResp, err = parseJSONResponse(body)
	default:
		if bytes.Contains(body, []byte("data:")) {
			rpcResp, err = parseSSEResponse(body, reqID)
		} else {
			rpcResp, err = parseJSONResponse(body)
		}
	}
	if err != nil {
		return nil, err
	}

	if rpcResp.Error != nil {
		return nil, &RPCError{
			Code:    rpcResp.Error.Code,
			Message: rpcResp.Error.Message,
		}
	}
	if len(bytes.TrimSpace(rpcResp.Result)) == 0 {
		return nil, fmt.Errorf("%w: empty json-rpc result", ErrInvalidMCPResponse)
	}

	return unwrapToolResult(rpcResp.Result)
}

func (c *MCPClient) getSessionID(accountID string) string {
	c.sessionMu.RLock()
	defer c.sessionMu.RUnlock()
	return c.sessions[accountID]
}

func (c *MCPClient) setSessionID(accountID, sid string) {
	c.sessionMu.Lock()
	c.sessions[accountID] = sid
	c.sessionMu.Unlock()
}

func (c *MCPClient) clearSessionID(accountID string) {
	c.sessionMu.Lock()
	delete(c.sessions, accountID)
	c.sessionMu.Unlock()
}

func parseJSONResponse(body []byte) (jsonRPCResponse, error) {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		return jsonRPCResponse{}, fmt.Errorf("%w: empty response body", ErrInvalidMCPResponse)
	}
	var rpcResp jsonRPCResponse
	if err := json.Unmarshal(trimmed, &rpcResp); err != nil {
		return jsonRPCResponse{}, fmt.Errorf("%w: %s", ErrInvalidMCPResponse, vault.Redact(err.Error()))
	}
	return rpcResp, nil
}

func parseSSEResponse(body []byte, expectedID int64) (jsonRPCResponse, error) {
	scanner := bufio.NewScanner(bytes.NewReader(body))
	scanner.Buffer(make([]byte, 0, 64*1024), maxMCPResponseBytes)

	var eventName string
	var dataLines []string
	var matched jsonRPCResponse
	var found bool

	flushFrame := func() error {
		if len(dataLines) == 0 {
			eventName = ""
			return nil
		}
		rawData := strings.TrimSpace(strings.Join(dataLines, "\n"))
		dataLines = dataLines[:0]
		defer func() { eventName = "" }()

		if rawData == "" || rawData == "[DONE]" {
			return nil
		}
		if eventName != "" && eventName != "message" {
			return nil
		}

		var candidate jsonRPCResponse
		if err := json.Unmarshal([]byte(rawData), &candidate); err != nil {
			return fmt.Errorf("%w: decode sse frame: %s", ErrInvalidMCPResponse, vault.Redact(err.Error()))
		}
		if candidate.Error == nil && len(bytes.TrimSpace(candidate.Result)) == 0 {
			return nil
		}
		if matchesRPCID(candidate.ID, expectedID) {
			matched = candidate
			found = true
			return nil
		}
		if !found {
			matched = candidate
			found = true
		}
		return nil
	}

	for scanner.Scan() {
		line := strings.TrimRight(scanner.Text(), "\r")
		if line == "" {
			if err := flushFrame(); err != nil {
				return jsonRPCResponse{}, err
			}
			continue
		}
		if strings.HasPrefix(line, ":") {
			continue
		}
		field, val, hasColon := strings.Cut(line, ":")
		if !hasColon {
			continue
		}
		val = strings.TrimPrefix(val, " ")
		switch field {
		case "event":
			eventName = val
		case "data":
			dataLines = append(dataLines, val)
		}
	}
	if err := scanner.Err(); err != nil {
		return jsonRPCResponse{}, fmt.Errorf("%w: scan sse stream: %s", ErrInvalidMCPResponse, vault.Redact(err.Error()))
	}
	if err := flushFrame(); err != nil {
		return jsonRPCResponse{}, err
	}
	if !found {
		return jsonRPCResponse{}, fmt.Errorf("%w: no json-rpc response frame found in sse stream", ErrInvalidMCPResponse)
	}
	return matched, nil
}

func matchesRPCID(rawID json.RawMessage, expected int64) bool {
	trimmed := strings.TrimSpace(string(rawID))
	if trimmed == "" || trimmed == "null" {
		return false
	}
	var num int64
	if err := json.Unmarshal(rawID, &num); err == nil {
		return num == expected
	}
	var str string
	if err := json.Unmarshal(rawID, &str); err == nil {
		return str == fmt.Sprintf("%d", expected)
	}
	return false
}

func unwrapToolResult(raw json.RawMessage) (json.RawMessage, error) {
	var envelope mcpToolCallResult
	if err := json.Unmarshal(raw, &envelope); err == nil && (len(envelope.Content) > 0 || len(envelope.StructuredContent) > 0 || envelope.IsError) {
		if envelope.IsError {
			msg := collectTextContent(envelope.Content)
			if msg == "" && len(envelope.StructuredContent) > 0 {
				msg = string(envelope.StructuredContent)
			}
			return nil, &RPCError{IsTool: true, Message: msg}
		}
		if len(bytes.TrimSpace(envelope.StructuredContent)) > 0 {
			return bytes.TrimSpace(envelope.StructuredContent), nil
		}
		text := strings.TrimSpace(collectTextContent(envelope.Content))
		if text != "" {
			if json.Valid([]byte(text)) {
				return json.RawMessage(text), nil
			}
			encoded, _ := json.Marshal(map[string]string{"text": text})
			return encoded, nil
		}
	}
	return bytes.TrimSpace(raw), nil
}

func collectTextContent(items []struct {
	Type string `json:"type"`
	Text string `json:"text"`
}) string {
	var parts []string
	for _, item := range items {
		if item.Text != "" {
			parts = append(parts, item.Text)
		}
	}
	return strings.Join(parts, "\n")
}
