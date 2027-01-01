package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/HuangYuChuh/difflo/internal/gateway"
)

const (
	defaultServerName   = "difflo"
	defaultMaxHTTPBytes = 4 << 20
	defaultImageTimeout = 120 * time.Second
)

type Option func(*Server)

func WithServerName(name string) Option {
	return func(s *Server) {
		if trimmed := strings.TrimSpace(name); trimmed != "" {
			s.serverName = trimmed
		}
	}
}

func WithImageTimeout(d time.Duration) Option {
	return func(s *Server) {
		if d >= 0 {
			s.imageTimeout = d
		}
	}
}

func WithMaxRequestBytes(limit int64) Option {
	return func(s *Server) {
		if limit > 0 {
			s.maxHTTPBytes = limit
		}
	}
}

type Server struct {
	serverName   string
	version      string
	jobs         gateway.JobService
	klingTools   gateway.KlingToolsService
	imageTimeout time.Duration
	maxHTTPBytes int64
}

func NewServer(version string, jobs gateway.JobService, opts ...Option) *Server {
	s := &Server{
		serverName:   defaultServerName,
		version:      version,
		jobs:         jobs,
		imageTimeout: defaultImageTimeout,
		maxHTTPBytes: defaultMaxHTTPBytes,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	return s
}

func parseEnvelope(raw []byte) (rpcEnvelope, *RPCResponse) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		resp := newErrorResponse(nil, CodeParseError, "Parse error")
		return rpcEnvelope{}, &resp
	}

	var probe any
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	if err := dec.Decode(&probe); err != nil {
		resp := newErrorResponse(nil, CodeParseError, "Parse error")
		return rpcEnvelope{}, &resp
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		resp := newErrorResponse(nil, CodeParseError, "Parse error")
		return rpcEnvelope{}, &resp
	}

	if _, ok := probe.(map[string]any); !ok {
		resp := newErrorResponse(nil, CodeInvalidRequest, "Invalid Request: expected JSON-RPC object")
		return rpcEnvelope{}, &resp
	}

	var env rpcEnvelope
	if err := json.Unmarshal(trimmed, &env); err != nil {
		resp := newErrorResponse(nil, CodeParseError, "Parse error")
		return rpcEnvelope{}, &resp
	}

	if !isValidRPCID(env.ID) {
		resp := newErrorResponse(nil, CodeInvalidRequest, "Invalid Request: id must be string or number")
		return rpcEnvelope{}, &resp
	}
	if env.JSONRPC != JSONRPCVersion || strings.TrimSpace(env.Method) == "" {
		resp := newErrorResponse(env.ID, CodeInvalidRequest, "Invalid Request: jsonrpc must be '2.0' and method must be non-empty")
		return rpcEnvelope{}, &resp
	}

	if pt := bytes.TrimSpace(env.Params); len(pt) > 0 && !bytes.Equal(pt, []byte("null")) && pt[0] != '{' {
		resp := newErrorResponse(env.ID, CodeInvalidParams, "Invalid params: params must be a JSON object")
		return rpcEnvelope{}, &resp
	}

	return env, nil
}

func parseCallToolParams(raw json.RawMessage) (CallToolParams, *RPCError) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return CallToolParams{}, &RPCError{
			Code:    CodeInvalidParams,
			Message: "tools/call requires params object with tool name",
		}
	}

	var params CallToolParams
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&params); err != nil {
		return CallToolParams{}, &RPCError{
			Code:    CodeInvalidParams,
			Message: fmt.Sprintf("invalid tools/call params: %v", err),
		}
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return CallToolParams{}, &RPCError{
			Code:    CodeInvalidParams,
			Message: "unexpected trailing data in tools/call params",
		}
	}
	if strings.TrimSpace(params.Name) == "" {
		return CallToolParams{}, &RPCError{
			Code:    CodeInvalidParams,
			Message: "tool name is required",
		}
	}
	return params, nil
}

func isStreamingToolCall(env rpcEnvelope) bool {
	if env.isNotification() || env.Method != "tools/call" {
		return false
	}
	params, rpcErr := parseCallToolParams(env.Params)
	if rpcErr != nil {
		return false
	}
	return params.Name == ToolGenerateImage
}

func (s *Server) dispatch(ctx context.Context, env rpcEnvelope, emit progressEmitter) *RPCResponse {
	if env.isNotification() {
		return nil
	}

	switch env.Method {
	case "initialize":
		res := InitializeResult{
			ProtocolVersion: ProtocolVersion,
			Capabilities: ServerCapabilities{
				Tools: map[string]any{},
			},
			ServerInfo: ServerInfo{
				Name:    s.serverName,
				Version: s.version,
			},
		}
		resp := newResultResponse(env.ID, res)
		return &resp

	case "ping":
		resp := newResultResponse(env.ID, map[string]any{})
		return &resp

	case "tools/list":
		resp := newResultResponse(env.ID, ListToolsResult{
			Tools: s.toolDefinitions(),
		})
		return &resp

	case "tools/call":
		params, rpcErr := parseCallToolParams(env.Params)
		if rpcErr != nil {
			resp := RPCResponse{
				JSONRPC: JSONRPCVersion,
				ID:      env.ID,
				Error:   rpcErr,
			}
			return &resp
		}
		result, callErr := s.executeToolCall(ctx, params, emit)
		if callErr != nil {
			resp := RPCResponse{
				JSONRPC: JSONRPCVersion,
				ID:      env.ID,
				Error:   callErr,
			}
			return &resp
		}
		resp := newResultResponse(env.ID, result)
		return &resp

	default:
		resp := newErrorResponse(env.ID, CodeMethodNotFound, fmt.Sprintf("Method not found: %s", env.Method))
		return &resp
	}
}
