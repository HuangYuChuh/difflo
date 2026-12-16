package mcp

import (
	"bytes"
	"encoding/json"
)

const (
	JSONRPCVersion  = "2.0"
	ProtocolVersion = "2025-03-26"

	CodeParseError     = -32700
	CodeInvalidRequest = -32600
	CodeMethodNotFound = -32601
	CodeInvalidParams  = -32602
	CodeInternalError  = -32603
)

type rpcEnvelope struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

func (e rpcEnvelope) isNotification() bool {
	return len(bytes.TrimSpace(e.ID)) == 0
}

func isValidRPCID(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return true
	}
	if bytes.Equal(trimmed, []byte("null")) {
		return false
	}
	switch trimmed[0] {
	case '"':
		var s string
		return json.Unmarshal(trimmed, &s) == nil
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		var n json.Number
		dec := json.NewDecoder(bytes.NewReader(trimmed))
		dec.UseNumber()
		if err := dec.Decode(&n); err != nil {
			return false
		}
		var extra any
		return dec.Decode(&extra) != nil
	default:
		return false
	}
}

type RPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"`
}

type RPCResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *RPCError       `json:"error,omitempty"`
}

type RPCNotification struct {
	JSONRPC string `json:"jsonrpc"`
	Method  string `json:"method"`
	Params  any    `json:"params,omitempty"`
}

type InitializeResult struct {
	ProtocolVersion string             `json:"protocolVersion"`
	Capabilities    ServerCapabilities `json:"capabilities"`
	ServerInfo      ServerInfo         `json:"serverInfo"`
}

type ServerCapabilities struct {
	Tools map[string]any `json:"tools"`
}

type ServerInfo struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

type ToolDefinition struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	InputSchema map[string]any `json:"inputSchema"`
}

type ListToolsResult struct {
	Tools []ToolDefinition `json:"tools"`
}

type CallToolParams struct {
	Name      string                     `json:"name"`
	Arguments json.RawMessage            `json:"arguments,omitempty"`
	Meta      map[string]json.RawMessage `json:"_meta,omitempty"`
}

type TextContent struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

type CallToolResult struct {
	Content           []TextContent `json:"content"`
	StructuredContent any           `json:"structuredContent,omitempty"`
	IsError           bool          `json:"isError"`
}

type ProgressParams struct {
	ProgressToken any    `json:"progressToken"`
	Progress      int    `json:"progress"`
	Total         int    `json:"total"`
	Message       string `json:"message,omitempty"`
}

func newErrorResponse(id json.RawMessage, code int, message string) RPCResponse {
	normID := bytes.TrimSpace(id)
	if len(normID) == 0 || !isValidRPCID(normID) {
		normID = []byte("null")
	}
	return RPCResponse{
		JSONRPC: JSONRPCVersion,
		ID:      normID,
		Error: &RPCError{
			Code:    code,
			Message: message,
		},
	}
}

func newResultResponse(id json.RawMessage, result any) RPCResponse {
	normID := bytes.TrimSpace(id)
	if len(normID) == 0 {
		normID = []byte("null")
	}
	return RPCResponse{
		JSONRPC: JSONRPCVersion,
		ID:      normID,
		Result:  result,
	}
}
