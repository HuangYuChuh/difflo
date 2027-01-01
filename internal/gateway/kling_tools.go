package gateway

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
)

// WithKlingToolsService wires Kling's extended creation tool routes onto the gateway Server.
func WithKlingToolsService(svc KlingToolsService) Option {
	return func(s *Server) {
		s.klingTools = svc
	}
}

func (s *Server) registerKlingProviderToolRoutes() {
	s.mux.HandleFunc("GET /v1/providers/kling/tools", s.handleKlingListTools)
	s.mux.HandleFunc("GET /v1/providers/kling/elements", s.handleKlingListElements)
	s.mux.HandleFunc("GET /v1/providers/kling/elements/{element_id}", s.handleKlingGetElement)
	s.mux.HandleFunc("POST /v1/providers/kling/elements", s.handleKlingCreateElement)
	s.mux.HandleFunc("PATCH /v1/providers/kling/elements/{element_id}", s.handleKlingUpdateElement)
	s.mux.HandleFunc("PUT /v1/providers/kling/elements/{element_id}", s.handleKlingUpdateElement)
	s.mux.HandleFunc("DELETE /v1/providers/kling/elements/{element_id}", s.handleKlingDeleteElement)
	s.mux.HandleFunc("GET /v1/providers/kling/motions", s.handleKlingListMotions)
	s.mux.HandleFunc("GET /v1/providers/kling/voices", s.handleKlingListVoices)
	s.mux.HandleFunc("POST /v1/providers/kling/voices", s.handleKlingCreateVoice)
	s.mux.HandleFunc("POST /v1/providers/kling/audio-edit", s.handleKlingAudioEdit)
}

func (s *Server) requireKlingTools(w http.ResponseWriter) (KlingToolsService, bool) {
	if s == nil || s.klingTools == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "service_unavailable", "kling tools service is not configured")
		return nil, false
	}
	return s.klingTools, true
}

func queryAccountAndTrace(r *http.Request) (string, string, error) {
	q := r.URL.Query()
	accountID := strings.TrimSpace(q.Get("account_id"))
	traceCamel := strings.TrimSpace(q.Get("taskTraceId"))
	traceSnake := strings.TrimSpace(q.Get("task_trace_id"))
	if traceCamel != "" && traceSnake != "" && traceCamel != traceSnake {
		return "", "", fmt.Errorf("%w: conflicting taskTraceId and task_trace_id query parameters", ErrInvalidRequest)
	}
	if traceCamel != "" {
		return accountID, traceCamel, nil
	}
	return accountID, traceSnake, nil
}

func mergeOptionalParam(fieldName, queryVal, bodyVal string) (string, error) {
	q := strings.TrimSpace(queryVal)
	b := strings.TrimSpace(bodyVal)
	if q != "" && b != "" && q != b {
		return "", fmt.Errorf("%w: conflicting %s in query string and request body", ErrInvalidRequest, fieldName)
	}
	if b != "" {
		return b, nil
	}
	return q, nil
}

func mergeTraceFields(camel, snake, queryTrace string) (string, error) {
	c := strings.TrimSpace(camel)
	sn := strings.TrimSpace(snake)
	if c != "" && sn != "" && c != sn {
		return "", fmt.Errorf("%w: conflicting taskTraceId and task_trace_id fields", ErrInvalidRequest)
	}
	bodyTrace := c
	if bodyTrace == "" {
		bodyTrace = sn
	}
	return mergeOptionalParam("taskTraceId", queryTrace, bodyTrace)
}

func (s *Server) decodeKlingToolJSON(w http.ResponseWriter, r *http.Request, dst any) bool {
	if err := decodeJSONBody(w, r, s.maxBodyBytes, dst, true); err != nil {
		if errors.Is(err, errPayloadTooLarge) {
			writeAPIError(w, http.StatusRequestEntityTooLarge, "request_too_large", err.Error())
			return false
		}
		writeAPIError(w, http.StatusBadRequest, "invalid_request", err.Error())
		return false
	}
	return true
}

func (s *Server) handleKlingListTools(w http.ResponseWriter, r *http.Request) {
	svc, ok := s.requireKlingTools(w)
	if !ok {
		return
	}
	accountID, _, err := queryAccountAndTrace(r)
	if err != nil {
		writeKlingToolError(w, err)
		return
	}
	out, err := svc.ListTools(WithRequestSource(r.Context(), "api"), accountID)
	if err != nil {
		writeKlingToolError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, sanitizeKlingToolsListOutput(out))
}

func (s *Server) handleKlingListElements(w http.ResponseWriter, r *http.Request) {
	svc, ok := s.requireKlingTools(w)
	if !ok {
		return
	}
	accountID, traceID, err := queryAccountAndTrace(r)
	if err != nil {
		writeKlingToolError(w, err)
		return
	}
	out, err := svc.ListElements(WithRequestSource(r.Context(), "api"), accountID, traceID)
	if err != nil {
		writeKlingToolError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, sanitizeKlingToolCallOutput(out))
}

func (s *Server) handleKlingGetElement(w http.ResponseWriter, r *http.Request) {
	svc, ok := s.requireKlingTools(w)
	if !ok {
		return
	}
	elementID := strings.TrimSpace(r.PathValue("element_id"))
	if elementID == "" {
		writeAPIError(w, http.StatusBadRequest, "invalid_request", "element_id is required")
		return
	}
	accountID, traceID, err := queryAccountAndTrace(r)
	if err != nil {
		writeKlingToolError(w, err)
		return
	}
	out, err := svc.GetElement(WithRequestSource(r.Context(), "api"), accountID, elementID, traceID)
	if err != nil {
		writeKlingToolError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, sanitizeKlingToolCallOutput(out))
}

type klingElementCreateRequest struct {
	AccountID        string                `json:"account_id,omitempty"`
	Name             string                `json:"name"`
	Description      string                `json:"description,omitempty"`
	Resource         *KlingElementResource `json:"resource,omitempty"`
	Tags             []string              `json:"tags,omitempty"`
	ReferenceIDs     []string              `json:"reference_ids,omitempty"`
	VoiceReferenceID string                `json:"voice_reference_id,omitempty"`
	TaskTraceID      string                `json:"taskTraceId,omitempty"`
	TaskTraceIDSnake string                `json:"task_trace_id,omitempty"`
}

func (s *Server) handleKlingCreateElement(w http.ResponseWriter, r *http.Request) {
	svc, ok := s.requireKlingTools(w)
	if !ok {
		return
	}
	qAccount, qTrace, err := queryAccountAndTrace(r)
	if err != nil {
		writeKlingToolError(w, err)
		return
	}
	var req klingElementCreateRequest
	if !s.decodeKlingToolJSON(w, r, &req) {
		return
	}
	accountID, err := mergeOptionalParam("account_id", qAccount, req.AccountID)
	if err != nil {
		writeKlingToolError(w, err)
		return
	}
	traceID, err := mergeTraceFields(req.TaskTraceID, req.TaskTraceIDSnake, qTrace)
	if err != nil {
		writeKlingToolError(w, err)
		return
	}
	out, err := svc.CreateElement(WithRequestSource(r.Context(), "api"), KlingElementCreateInput{
		AccountID:        accountID,
		Name:             req.Name,
		Description:      req.Description,
		Resource:         req.Resource,
		Tags:             req.Tags,
		ReferenceIDs:     req.ReferenceIDs,
		VoiceReferenceID: req.VoiceReferenceID,
		TaskTraceID:      traceID,
	})
	if err != nil {
		writeKlingToolError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, sanitizeKlingToolCallOutput(out))
}

type klingElementUpdateRequest struct {
	AccountID        string                `json:"account_id,omitempty"`
	ID               string                `json:"id,omitempty"`
	Name             string                `json:"name,omitempty"`
	Description      string                `json:"description,omitempty"`
	Resource         *KlingElementResource `json:"resource,omitempty"`
	Tags             []string              `json:"tags,omitempty"`
	ReferenceIDs     []string              `json:"reference_ids,omitempty"`
	VoiceReferenceID string                `json:"voice_reference_id,omitempty"`
	TaskTraceID      string                `json:"taskTraceId,omitempty"`
	TaskTraceIDSnake string                `json:"task_trace_id,omitempty"`
}

func (s *Server) handleKlingUpdateElement(w http.ResponseWriter, r *http.Request) {
	svc, ok := s.requireKlingTools(w)
	if !ok {
		return
	}
	pathID := strings.TrimSpace(r.PathValue("element_id"))
	if pathID == "" {
		writeAPIError(w, http.StatusBadRequest, "invalid_request", "element_id is required")
		return
	}
	qAccount, qTrace, err := queryAccountAndTrace(r)
	if err != nil {
		writeKlingToolError(w, err)
		return
	}
	var req klingElementUpdateRequest
	if !s.decodeKlingToolJSON(w, r, &req) {
		return
	}
	if bodyID := strings.TrimSpace(req.ID); bodyID != "" && bodyID != pathID {
		writeAPIError(w, http.StatusBadRequest, "invalid_request", "body id must match path element_id")
		return
	}
	accountID, err := mergeOptionalParam("account_id", qAccount, req.AccountID)
	if err != nil {
		writeKlingToolError(w, err)
		return
	}
	traceID, err := mergeTraceFields(req.TaskTraceID, req.TaskTraceIDSnake, qTrace)
	if err != nil {
		writeKlingToolError(w, err)
		return
	}
	out, err := svc.UpdateElement(WithRequestSource(r.Context(), "api"), KlingElementUpdateInput{
		AccountID:        accountID,
		ElementID:        pathID,
		Name:             req.Name,
		Description:      req.Description,
		Resource:         req.Resource,
		Tags:             req.Tags,
		ReferenceIDs:     req.ReferenceIDs,
		VoiceReferenceID: req.VoiceReferenceID,
		TaskTraceID:      traceID,
	})
	if err != nil {
		writeKlingToolError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, sanitizeKlingToolCallOutput(out))
}

type klingDeleteBody struct {
	AccountID        string `json:"account_id,omitempty"`
	TaskTraceID      string `json:"taskTraceId,omitempty"`
	TaskTraceIDSnake string `json:"task_trace_id,omitempty"`
}

func (s *Server) handleKlingDeleteElement(w http.ResponseWriter, r *http.Request) {
	svc, ok := s.requireKlingTools(w)
	if !ok {
		return
	}
	elementID := strings.TrimSpace(r.PathValue("element_id"))
	if elementID == "" {
		writeAPIError(w, http.StatusBadRequest, "invalid_request", "element_id is required")
		return
	}
	qAccount, qTrace, err := queryAccountAndTrace(r)
	if err != nil {
		writeKlingToolError(w, err)
		return
	}
	accountID := qAccount
	traceID := qTrace
	if r.Body != nil && r.ContentLength != 0 {
		limited := http.MaxBytesReader(w, r.Body, s.maxBodyBytes)
		defer func() { _ = limited.Close() }()
		raw, readErr := io.ReadAll(limited)
		if readErr != nil {
			var maxErr *http.MaxBytesError
			if errors.As(readErr, &maxErr) {
				writeAPIError(w, http.StatusRequestEntityTooLarge, "request_too_large", errPayloadTooLarge.Error())
				return
			}
			writeAPIError(w, http.StatusBadRequest, "invalid_request", readErr.Error())
			return
		}
		if len(bytes.TrimSpace(raw)) > 0 {
			var body klingDeleteBody
			dec := json.NewDecoder(bytes.NewReader(raw))
			dec.DisallowUnknownFields()
			if err := dec.Decode(&body); err != nil {
				writeAPIError(w, http.StatusBadRequest, "invalid_request", err.Error())
				return
			}
			var extra any
			if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
				writeAPIError(w, http.StatusBadRequest, "invalid_request", "unexpected trailing JSON data")
				return
			}
			accountID, err = mergeOptionalParam("account_id", qAccount, body.AccountID)
			if err != nil {
				writeKlingToolError(w, err)
				return
			}
			traceID, err = mergeTraceFields(body.TaskTraceID, body.TaskTraceIDSnake, qTrace)
			if err != nil {
				writeKlingToolError(w, err)
				return
			}
		}
	}
	out, err := svc.DeleteElement(WithRequestSource(r.Context(), "api"), accountID, elementID, traceID)
	if err != nil {
		writeKlingToolError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, sanitizeKlingToolCallOutput(out))
}

func (s *Server) handleKlingListMotions(w http.ResponseWriter, r *http.Request) {
	svc, ok := s.requireKlingTools(w)
	if !ok {
		return
	}
	accountID, traceID, err := queryAccountAndTrace(r)
	if err != nil {
		writeKlingToolError(w, err)
		return
	}
	out, err := svc.ListMotions(WithRequestSource(r.Context(), "api"), accountID, traceID)
	if err != nil {
		writeKlingToolError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, sanitizeKlingToolCallOutput(out))
}

func (s *Server) handleKlingListVoices(w http.ResponseWriter, r *http.Request) {
	svc, ok := s.requireKlingTools(w)
	if !ok {
		return
	}
	accountID, traceID, err := queryAccountAndTrace(r)
	if err != nil {
		writeKlingToolError(w, err)
		return
	}
	out, err := svc.ListVoices(WithRequestSource(r.Context(), "api"), accountID, traceID)
	if err != nil {
		writeKlingToolError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, sanitizeKlingToolCallOutput(out))
}

type klingVoiceCreateRequest struct {
	AccountID        string         `json:"account_id,omitempty"`
	Name             string         `json:"name,omitempty"`
	Description      string         `json:"description,omitempty"`
	URL              string         `json:"url,omitempty"`
	ReferenceID      string         `json:"reference_id,omitempty"`
	ReferenceIDs     []string       `json:"reference_ids,omitempty"`
	Tags             []string       `json:"tags,omitempty"`
	Arguments        map[string]any `json:"arguments,omitempty"`
	TaskTraceID      string         `json:"taskTraceId,omitempty"`
	TaskTraceIDSnake string         `json:"task_trace_id,omitempty"`
}

func (s *Server) handleKlingCreateVoice(w http.ResponseWriter, r *http.Request) {
	svc, ok := s.requireKlingTools(w)
	if !ok {
		return
	}
	qAccount, qTrace, err := queryAccountAndTrace(r)
	if err != nil {
		writeKlingToolError(w, err)
		return
	}
	var req klingVoiceCreateRequest
	if !s.decodeKlingToolJSON(w, r, &req) {
		return
	}
	accountID, err := mergeOptionalParam("account_id", qAccount, req.AccountID)
	if err != nil {
		writeKlingToolError(w, err)
		return
	}
	traceID, err := mergeTraceFields(req.TaskTraceID, req.TaskTraceIDSnake, qTrace)
	if err != nil {
		writeKlingToolError(w, err)
		return
	}
	out, err := svc.CreateVoice(WithRequestSource(r.Context(), "api"), KlingVoiceCreateInput{
		AccountID:    accountID,
		Name:         req.Name,
		Description:  req.Description,
		URL:          req.URL,
		ReferenceID:  req.ReferenceID,
		ReferenceIDs: req.ReferenceIDs,
		Tags:         req.Tags,
		Arguments:    req.Arguments,
		TaskTraceID:  traceID,
	})
	if err != nil {
		writeKlingToolError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, sanitizeKlingToolCallOutput(out))
}

type klingAudioEditRequest struct {
	AccountID        string                    `json:"account_id,omitempty"`
	IdempotencyKey   string                    `json:"idempotency_key,omitempty"`
	Model            string                    `json:"model,omitempty"`
	Prompt           string                    `json:"prompt,omitempty"`
	Arguments        json.RawMessage           `json:"arguments,omitempty"`
	Inputs           []KlingAudioEditInputItem `json:"inputs,omitempty"`
	ReferenceIDs     []string                  `json:"reference_ids,omitempty"`
	Rationale        string                    `json:"rationale,omitempty"`
	WorkflowSource   string                    `json:"workflowSource,omitempty"`
	TaskTraceID      string                    `json:"taskTraceId,omitempty"`
	TaskTraceIDSnake string                    `json:"task_trace_id,omitempty"`
}

func (s *Server) handleKlingAudioEdit(w http.ResponseWriter, r *http.Request) {
	svc, ok := s.requireKlingTools(w)
	if !ok {
		return
	}
	qAccount, qTrace, err := queryAccountAndTrace(r)
	if err != nil {
		writeKlingToolError(w, err)
		return
	}
	var req klingAudioEditRequest
	if !s.decodeKlingToolJSON(w, r, &req) {
		return
	}
	accountID, err := mergeOptionalParam("account_id", qAccount, req.AccountID)
	if err != nil {
		writeKlingToolError(w, err)
		return
	}
	traceID, err := mergeTraceFields(req.TaskTraceID, req.TaskTraceIDSnake, qTrace)
	if err != nil {
		writeKlingToolError(w, err)
		return
	}
	argMap, err := ParseAudioEditArguments(req.Arguments)
	if err != nil {
		writeKlingToolError(w, err)
		return
	}
	idemKey := strings.TrimSpace(req.IdempotencyKey)
	if idemKey == "" {
		idemKey = strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	}
	out, err := svc.SubmitAudioEdit(WithRequestSource(r.Context(), "api"), KlingAudioEditInput{
		AccountID:      accountID,
		IdempotencyKey: idemKey,
		Model:          req.Model,
		Prompt:         req.Prompt,
		Arguments:      argMap,
		Inputs:         req.Inputs,
		ReferenceIDs:   req.ReferenceIDs,
		Rationale:      req.Rationale,
		WorkflowSource: req.WorkflowSource,
		TaskTraceID:    traceID,
	})
	if err != nil {
		writeKlingToolError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, sanitizeKlingAudioEditOutput(out))
}

func writeKlingToolError(w http.ResponseWriter, err error) {
	msg := SanitizeMessage(err.Error())
	switch {
	case errors.Is(err, ErrInvalidRequest):
		writeAPIError(w, http.StatusBadRequest, "invalid_request", msg)
	case errors.Is(err, ErrKlingToolUnavailable):
		writeAPIError(w, http.StatusForbidden, "tool_unavailable", msg)
	case errors.Is(err, ErrKlingAuthorizationRequired):
		writeAPIError(w, http.StatusForbidden, "authorization_required", msg)
	case errors.Is(err, ErrKlingNotFound), errors.Is(err, ErrKlingAccountNotFound):
		writeAPIError(w, http.StatusNotFound, "not_found", msg)
	case errors.Is(err, ErrServiceUnavailable):
		writeAPIError(w, http.StatusServiceUnavailable, "service_unavailable", msg)
	default:
		writeAPIError(w, http.StatusBadGateway, "upstream_error", msg)
	}
}
