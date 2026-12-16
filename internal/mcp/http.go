package mcp

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
)

func (s *Server) StreamableHTTPHandler() http.Handler {
	return s
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeHTTPJSON(w, http.StatusMethodNotAllowed, newErrorResponse(nil, CodeInvalidRequest, "Method Not Allowed: use POST"))
		return
	}

	if r.Body == nil {
		writeHTTPJSON(w, http.StatusBadRequest, newErrorResponse(nil, CodeParseError, "Parse error"))
		return
	}

	limited := http.MaxBytesReader(w, r.Body, s.maxHTTPBytes)
	defer func() { _ = limited.Close() }()

	raw, err := io.ReadAll(limited)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeHTTPJSON(w, http.StatusRequestEntityTooLarge, newErrorResponse(nil, CodeInvalidRequest, "Request body too large"))
			return
		}
		writeHTTPJSON(w, http.StatusBadRequest, newErrorResponse(nil, CodeParseError, "Parse error"))
		return
	}

	env, errResp := parseEnvelope(raw)
	if errResp != nil {
		writeHTTPJSON(w, http.StatusBadRequest, errResp)
		return
	}

	if env.isNotification() {
		s.dispatch(r.Context(), env, nil)
		w.WriteHeader(http.StatusAccepted)
		return
	}

	if acceptsEventStream(r) && isStreamingToolCall(env) {
		s.serveStreamingToolCall(w, r, env)
		return
	}

	resp := s.dispatch(r.Context(), env, nil)
	if resp == nil {
		w.WriteHeader(http.StatusAccepted)
		return
	}
	writeHTTPJSON(w, http.StatusOK, resp)
}

func (s *Server) serveStreamingToolCall(w http.ResponseWriter, r *http.Request, env rpcEnvelope) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeHTTPJSON(w, http.StatusInternalServerError, newErrorResponse(env.ID, CodeInternalError, "ResponseWriter does not support streaming"))
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	var writeMu sync.Mutex
	writeSSEMessage := func(payload any) error {
		encoded, err := json.Marshal(payload)
		if err != nil {
			return err
		}
		writeMu.Lock()
		defer writeMu.Unlock()
		if _, err := fmt.Fprintf(w, "event: message\ndata: %s\n\n", encoded); err != nil {
			return err
		}
		flusher.Flush()
		return nil
	}

	emitProgress := func(params ProgressParams) {
		_ = writeSSEMessage(RPCNotification{
			JSONRPC: JSONRPCVersion,
			Method:  "notifications/progress",
			Params:  params,
		})
	}

	resp := s.dispatch(r.Context(), env, emitProgress)
	if resp != nil {
		_ = writeSSEMessage(resp)
	}
}

func acceptsEventStream(r *http.Request) bool {
	for _, val := range r.Header.Values("Accept") {
		for _, part := range strings.Split(val, ",") {
			mediaType := strings.TrimSpace(strings.SplitN(part, ";", 2)[0])
			if strings.EqualFold(mediaType, "text/event-stream") {
				return true
			}
		}
	}
	return false
}

func writeHTTPJSON(w http.ResponseWriter, status int, payload any) {
	encoded, err := json.Marshal(payload)
	if err != nil {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":null,"error":{"code":-32603,"message":"Internal error"}}` + "\n"))
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_, _ = w.Write(append(encoded, '\n'))
}
