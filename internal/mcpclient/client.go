package mcpclient

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/HuangYuChuh/difflo/internal/vault"
)

const (
	// MCPProtocolVersion 是 Streamable HTTP MCP 标准协议版本。
	MCPProtocolVersion = "2025-03-26"
)

var (
	// ErrToolNotAllowed 表示调用了不在安全白名单内的 MCP 工具。
	ErrToolNotAllowed = errors.New("mcpclient: tool is not in security whitelist")
	// ErrInvalidMCPResponse 表示上游返回的 JSON-RPC 2.0 或 SSE 响应格式非法。
	ErrInvalidMCPResponse = errors.New("mcpclient: invalid json-rpc response")
)

// HandshakeMode 控制客户端发起业务请求前的 MCP 会话握手策略。
type HandshakeMode uint8

const (
	// HandshakeNone 默认不主动发送额外 initialize 握手请求（与无状态或隐式会话 MCP 端点字节级兼容）。
	HandshakeNone HandshakeMode = iota
	// HandshakeLazyInitialize 在账号首次发起请求或会话 404 过期后按需执行 initialize + notifications/initialized。
	HandshakeLazyInitialize
)

// RPCError 表示 JSON-RPC 2.0 错误或 MCP 工具执行返回的业务错误。
type RPCError struct {
	Code    int
	Message string
	IsTool  bool
	// 同时出现文本和结构化结果时，保留另一份证据供提交方核对，不写入错误消息。
	StructuredContent json.RawMessage `json:"-"`
}

func (e *RPCError) Error() string {
	msg := vault.Redact(strings.TrimSpace(e.Message))
	if msg == "" {
		msg = "unknown rpc error"
	}
	if e.IsTool {
		return fmt.Sprintf("mcp tool error: %s", msg)
	}
	return fmt.Sprintf("mcp rpc error (%d): %s", e.Code, msg)
}

// HTTPError 表示 MCP 端点返回的非 2xx HTTP 状态错误，保留状态码与脱敏后的挑战头。
type HTTPError struct {
	StatusCode      int
	Operation       string
	Body            string
	WWWAuthenticate []string
}

func (e *HTTPError) Error() string {
	return fmt.Sprintf("mcpclient: %s returned http %d: %s", e.Operation, e.StatusCode, vault.Redact(e.Body))
}

// ToolInfo 描述 tools/list 返回的单个 MCP 工具元数据。
type ToolInfo struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	InputSchema json.RawMessage `json:"inputSchema,omitempty"`
}

type mcpToolCallResult struct {
	Content []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	} `json:"content"`
	StructuredContent json.RawMessage `json:"structuredContent,omitempty"`
	IsError           bool            `json:"isError,omitempty"`
}

// ClientConfig 定义 Streamable HTTP MCP 客户端配置。
type ClientConfig struct {
	Endpoint        string
	HTTPClient      *http.Client
	HandshakeMode   HandshakeMode
	AllowedTools    map[string]struct{}
	IdempotentTools map[string]struct{}
	ClientName      string
	ClientVersion   string
}

type accountSession struct {
	mu          sync.Mutex
	initialized bool
	sessionID   string
	generation  uint64
}

// Client 实现协议版本 2025-03-26 的 Streamable HTTP MCP 客户端。
type Client struct {
	endpoint        string
	httpClient      *http.Client
	handshakeMode   HandshakeMode
	enforceTools    bool
	allowedTools    map[string]struct{}
	idempotentTools map[string]struct{}
	clientName      string
	clientVersion   string
	nextID          atomic.Int64

	accountsMu sync.Mutex
	accounts   map[string]*accountSession
}

// NewClient 创建通用 Streamable HTTP MCP 客户端。
func NewClient(cfg ClientConfig) *Client {
	httpClient := cfg.HTTPClient
	if httpClient == nil {
		httpClient = NewHTTPClient(60*time.Second, true)
	}
	var allowed map[string]struct{}
	enforceTools := cfg.AllowedTools != nil
	if enforceTools {
		allowed = make(map[string]struct{}, len(cfg.AllowedTools))
		for k := range cfg.AllowedTools {
			if clean := strings.TrimSpace(k); clean != "" {
				allowed[clean] = struct{}{}
			}
		}
	}
	idempotent := make(map[string]struct{}, len(cfg.IdempotentTools))
	for k := range cfg.IdempotentTools {
		if clean := strings.TrimSpace(k); clean != "" {
			idempotent[clean] = struct{}{}
		}
	}
	clientName := strings.TrimSpace(cfg.ClientName)
	if clientName == "" {
		clientName = "difflo"
	}
	clientVersion := strings.TrimSpace(cfg.ClientVersion)
	if clientVersion == "" {
		clientVersion = "0.1.0"
	}
	return &Client{
		endpoint:        strings.TrimSpace(cfg.Endpoint),
		httpClient:      httpClient,
		handshakeMode:   cfg.HandshakeMode,
		enforceTools:    enforceTools,
		allowedTools:    allowed,
		idempotentTools: idempotent,
		clientName:      clientName,
		clientVersion:   clientVersion,
		accounts:        make(map[string]*accountSession),
	}
}

// Endpoint 返回客户端绑定的 Remote HTTP MCP 端点 URL。
func (c *Client) Endpoint() string {
	return c.endpoint
}

// IsAllowedTool 判断工具名是否位于客户端允许白名单内。
func (c *Client) IsAllowedTool(toolName string) bool {
	clean := strings.TrimSpace(toolName)
	if clean == "" {
		return false
	}
	if !c.enforceTools {
		return true
	}
	_, ok := c.allowedTools[clean]
	return ok
}

// CallTool 校验工具白名单后调用 tools/call；若只读幂等工具遇 HTTP 404 会话过期，在代次锁保护下执行单次重握手重放。
func (c *Client) CallTool(
	ctx context.Context,
	accountID string,
	accessToken vault.SecretString,
	toolName string,
	args map[string]any,
) (json.RawMessage, error) {
	result, err := c.callTool(ctx, accountID, accessToken, toolName, args)
	if err != nil {
		return nil, err
	}
	return unwrapToolResult(result)
}

func (c *Client) callTool(ctx context.Context, accountID string, accessToken vault.SecretString, toolName string,
	args map[string]any) (json.RawMessage, error) {
	cleanTool := strings.TrimSpace(toolName)
	if !c.IsAllowedTool(cleanTool) {
		return nil, fmt.Errorf("%w: %q", ErrToolNotAllowed, cleanTool)
	}
	if c.endpoint == "" {
		return nil, fmt.Errorf("%w: mcp endpoint is empty", ErrInvalidMCPResponse)
	}
	if args == nil {
		args = map[string]any{}
	}
	params := map[string]any{
		"name":      cleanTool,
		"arguments": args,
	}
	_, isIdempotent := c.idempotentTools[cleanTool]
	return c.callRPCWithSessionRecovery(ctx, accountID, accessToken, "tools/call", cleanTool, params, isIdempotent)
}

// CallSubmission 保留成功响应中并列的文本和结构化内容，避免丢失任一部分的受理证据。
func (c *Client) CallSubmission(ctx context.Context, accountID string, accessToken vault.SecretString, toolName string,
	args map[string]any) (json.RawMessage, []byte, error) {
	result, err := c.callTool(ctx, accountID, accessToken, toolName, args)
	if err != nil {
		return nil, nil, err
	}
	return submissionParts(result)
}

// ListTools 调用 tools/list 获取上游暴露的全部工具定义（自动遍历 nextCursor 分页，只读幂等支持 404 单次重握手）。
func (c *Client) ListTools(
	ctx context.Context,
	accountID string,
	accessToken vault.SecretString,
) ([]ToolInfo, error) {
	if c.endpoint == "" {
		return nil, fmt.Errorf("%w: mcp endpoint is empty", ErrInvalidMCPResponse)
	}
	var (
		allTools []ToolInfo
		cursor   string
	)
	for page := 0; page < 32; page++ {
		var params map[string]any
		if cursor != "" {
			params = map[string]any{"cursor": cursor}
		}
		rawResult, err := c.callRPCWithSessionRecovery(ctx, accountID, accessToken, "tools/list", "tools/list", params, true)
		if err != nil {
			return nil, err
		}
		var parsed struct {
			Tools      []ToolInfo `json:"tools"`
			NextCursor string     `json:"nextCursor"`
		}
		if err := json.Unmarshal(rawResult, &parsed); err != nil {
			return nil, fmt.Errorf("%w: decode tools/list: %s", ErrInvalidMCPResponse, vault.Redact(err.Error()))
		}
		allTools = append(allTools, parsed.Tools...)
		next := strings.TrimSpace(parsed.NextCursor)
		if next == "" || next == cursor {
			break
		}
		cursor = next
	}
	return allTools, nil
}

func (c *Client) callRPCWithSessionRecovery(
	ctx context.Context,
	accountID string,
	accessToken vault.SecretString,
	rpcMethod string,
	opLabel string,
	params map[string]any,
	canReplayOn404 bool,
) (json.RawMessage, error) {
	sess := c.sessionForAccount(accountID)

	for attempt := 0; attempt < 2; attempt++ {
		gen, sid, err := c.ensureSession(ctx, sess, accessToken)
		if err != nil {
			return nil, err
		}

		res, statusErr, err := c.doSingleRPC(ctx, sess, gen, sid, accessToken, rpcMethod, opLabel, params)
		if err == nil {
			return res, nil
		}

		if statusErr == nil {
			return nil, err
		}

		if statusErr.StatusCode == http.StatusUnauthorized {
			c.invalidateGeneration(sess, gen)
			return nil, err
		}

		if statusErr.StatusCode == http.StatusNotFound {
			hadSession := sid != "" || c.handshakeMode == HandshakeLazyInitialize
			c.invalidateGeneration(sess, gen)
			if attempt == 0 && hadSession && canReplayOn404 {
				if reinitErr := c.reinitializeAfter404(ctx, sess, gen, accessToken); reinitErr != nil {
					return nil, reinitErr
				}
				continue
			}
		}
		return nil, err
	}
	return nil, fmt.Errorf("%w: session recovery exhausted", ErrInvalidMCPResponse)
}

func (c *Client) sessionForAccount(accountID string) *accountSession {
	c.accountsMu.Lock()
	defer c.accountsMu.Unlock()
	sess, ok := c.accounts[accountID]
	if !ok {
		sess = &accountSession{}
		c.accounts[accountID] = sess
	}
	return sess
}

func (c *Client) ensureSession(ctx context.Context, sess *accountSession, accessToken vault.SecretString) (uint64, string, error) {
	sess.mu.Lock()
	defer sess.mu.Unlock()

	if c.handshakeMode != HandshakeLazyInitialize || sess.initialized {
		return sess.generation, sess.sessionID, nil
	}
	if err := c.performInitializeLocked(ctx, sess, accessToken); err != nil {
		return 0, "", err
	}
	return sess.generation, sess.sessionID, nil
}

func (c *Client) reinitializeAfter404(
	ctx context.Context,
	sess *accountSession,
	failedGen uint64,
	accessToken vault.SecretString,
) error {
	sess.mu.Lock()
	defer sess.mu.Unlock()

	if c.handshakeMode != HandshakeLazyInitialize {
		if sess.generation == failedGen {
			sess.sessionID = ""
			sess.initialized = false
			sess.generation++
		}
		return nil
	}

	if sess.initialized && sess.generation > failedGen {
		return nil
	}
	return c.performInitializeLocked(ctx, sess, accessToken)
}

func (c *Client) invalidateGeneration(sess *accountSession, targetGen uint64) {
	sess.mu.Lock()
	if sess.generation == targetGen && (sess.initialized || sess.sessionID != "") {
		sess.initialized = false
		sess.sessionID = ""
		sess.generation++
	}
	sess.mu.Unlock()
}

func (c *Client) adoptResponseSessionID(sess *accountSession, baseGen uint64, newSID string) {
	if newSID == "" {
		return
	}
	sess.mu.Lock()
	if sess.generation == baseGen && sess.sessionID != newSID {
		sess.sessionID = newSID
		if sess.generation == 0 {
			sess.generation = 1
		}
	}
	sess.mu.Unlock()
}

func (c *Client) performInitializeLocked(ctx context.Context, sess *accountSession, accessToken vault.SecretString) error {
	initID := c.nextID.Add(1)
	initReq := jsonRPCRequest{
		JSONRPC: "2.0",
		ID:      &initID,
		Method:  "initialize",
		Params: map[string]any{
			"protocolVersion": MCPProtocolVersion,
			"capabilities":    map[string]any{},
			"clientInfo": map[string]any{
				"name":    c.clientName,
				"version": c.clientVersion,
			},
		},
	}

	resp, err := c.postJSONRPC(ctx, accessToken, "", initReq, "initialize")
	if err != nil {
		return err
	}

	newSID := strings.TrimSpace(resp.Header.Get("Mcp-Session-Id"))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, MaxMCPResponseBytes))
		_ = resp.Body.Close()
		return &HTTPError{
			StatusCode:      resp.StatusCode,
			Operation:       "initialize",
			Body:            string(body),
			WWWAuthenticate: resp.Header.Values("WWW-Authenticate"),
		}
	}

	rpcResp, err := parseDualModalRPCResponse(resp.Body, resp.Header.Get("Content-Type"), initID)
	if err != nil {
		return err
	}
	if rpcResp.Error != nil {
		return &RPCError{Code: rpcResp.Error.Code, Message: rpcResp.Error.Message}
	}

	notifyReq := jsonRPCRequest{
		JSONRPC: "2.0",
		Method:  "notifications/initialized",
	}
	notifyResp, notifyErr := c.postJSONRPC(ctx, accessToken, newSID, notifyReq, "notifications/initialized")
	if notifyErr != nil {
		return notifyErr
	}
	if sidFromNotify := strings.TrimSpace(notifyResp.Header.Get("Mcp-Session-Id")); sidFromNotify != "" && newSID == "" {
		newSID = sidFromNotify
	}
	notifyBody, _ := io.ReadAll(io.LimitReader(notifyResp.Body, 64*1024))
	_ = notifyResp.Body.Close()
	if notifyResp.StatusCode < 200 || notifyResp.StatusCode >= 300 {
		return &HTTPError{
			StatusCode:      notifyResp.StatusCode,
			Operation:       "notifications/initialized",
			Body:            string(notifyBody),
			WWWAuthenticate: notifyResp.Header.Values("WWW-Authenticate"),
		}
	}

	sess.sessionID = newSID
	sess.initialized = true
	sess.generation++
	return nil
}

func (c *Client) doSingleRPC(
	ctx context.Context,
	sess *accountSession,
	gen uint64,
	sid string,
	accessToken vault.SecretString,
	rpcMethod string,
	opLabel string,
	params map[string]any,
) (json.RawMessage, *HTTPError, error) {
	reqID := c.nextID.Add(1)
	payload := jsonRPCRequest{
		JSONRPC: "2.0",
		ID:      &reqID,
		Method:  rpcMethod,
		Params:  params,
	}

	resp, err := c.postJSONRPC(ctx, accessToken, sid, payload, opLabel)
	if err != nil {
		return nil, nil, err
	}

	if respSID := strings.TrimSpace(resp.Header.Get("Mcp-Session-Id")); respSID != "" {
		c.adoptResponseSessionID(sess, gen, respSID)
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, MaxMCPResponseBytes))
		_ = resp.Body.Close()
		if readErr != nil {
			return nil, nil, fmt.Errorf("mcpclient: read %s response: %s", opLabel, vault.Redact(readErr.Error()))
		}
		httpErr := &HTTPError{
			StatusCode:      resp.StatusCode,
			Operation:       opLabel,
			Body:            string(body),
			WWWAuthenticate: resp.Header.Values("WWW-Authenticate"),
		}
		return nil, httpErr, httpErr
	}

	rpcResp, err := parseDualModalRPCResponse(resp.Body, resp.Header.Get("Content-Type"), reqID)
	if err != nil {
		return nil, nil, err
	}
	if rpcResp.Error != nil {
		return nil, nil, &RPCError{
			Code:    rpcResp.Error.Code,
			Message: rpcResp.Error.Message,
		}
	}
	if len(bytes.TrimSpace(rpcResp.Result)) == 0 {
		return nil, nil, fmt.Errorf("%w: empty json-rpc result", ErrInvalidMCPResponse)
	}
	return rpcResp.Result, nil, nil
}

func (c *Client) postJSONRPC(
	ctx context.Context,
	accessToken vault.SecretString,
	sessionID string,
	payload jsonRPCRequest,
	opLabel string,
) (*http.Response, error) {
	rawReq, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("mcpclient: encode %s request: %s", opLabel, vault.Redact(err.Error()))
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(rawReq))
	if err != nil {
		return nil, fmt.Errorf("mcpclient: build %s request: %s", opLabel, vault.Redact(err.Error()))
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("MCP-Protocol-Version", MCPProtocolVersion)
	if !accessToken.IsEmpty() {
		req.Header.Set("Authorization", "Bearer "+accessToken.Expose())
	}
	if sessionID != "" {
		req.Header.Set("Mcp-Session-Id", sessionID)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("mcpclient: call %s failed: %s", opLabel, vault.Redact(err.Error()))
	}
	return resp, nil
}

func submissionParts(raw json.RawMessage) (json.RawMessage, []byte, error) {
	var envelope mcpToolCallResult
	if json.Unmarshal(raw, &envelope) == nil && !envelope.IsError && len(envelope.StructuredContent) > 0 {
		text := strings.TrimSpace(collectTextContent(envelope.Content))
		return envelope.StructuredContent, []byte(text), nil
	}
	result, err := unwrapToolResult(raw)
	return result, nil, err
}

func unwrapToolResult(raw json.RawMessage) (json.RawMessage, error) {
	var envelope mcpToolCallResult
	if err := json.Unmarshal(raw, &envelope); err == nil && (len(envelope.Content) > 0 || len(envelope.StructuredContent) > 0 || envelope.IsError) {
		if envelope.IsError {
			msg := collectTextContent(envelope.Content)
			structured := bytes.TrimSpace(envelope.StructuredContent)
			if msg == "" {
				msg, structured = string(structured), nil
			}
			return nil, &RPCError{IsTool: true, Message: msg, StructuredContent: structured}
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
