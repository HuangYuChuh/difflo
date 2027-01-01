package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"
)

var (
	ErrKlingToolUnavailable       = errors.New("kling tool unavailable for account")
	ErrKlingAuthorizationRequired = errors.New("kling authorization required")
	ErrKlingNotFound              = errors.New("kling resource not found")
	ErrKlingUpstreamError         = errors.New("kling upstream error")
	ErrKlingSubmitUncertain       = fmt.Errorf("%w: submission unconfirmed (submit_uncertain), do not resubmit", ErrKlingUpstreamError)
)

type KlingAccountToolView struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	InputSchema json.RawMessage `json:"inputSchema,omitempty"`
}

type KlingToolsListOutput struct {
	Provider  string                 `json:"provider"`
	AccountID string                 `json:"account_id"`
	Region    string                 `json:"region"`
	Tools     []KlingAccountToolView `json:"tools"`
}

type KlingToolCallOutput struct {
	Provider  string          `json:"provider"`
	AccountID string          `json:"account_id"`
	Region    string          `json:"region"`
	Tool      string          `json:"tool"`
	Result    json.RawMessage `json:"result"`
}

type KlingElementSecondaryInput struct {
	Name      string `json:"name"`
	InputType string `json:"inputType"`
	URL       string `json:"url,omitempty"`
	VoiceID   string `json:"voiceId,omitempty"`
}

type KlingElementResource struct {
	Cover     string                       `json:"cover,omitempty"`
	Secondary []KlingElementSecondaryInput `json:"secondary,omitempty"`
	Video     string                       `json:"video,omitempty"`
	Voice     string                       `json:"voice,omitempty"`
}

type KlingElementCreateInput struct {
	AccountID        string                `json:"account_id,omitempty"`
	Name             string                `json:"name"`
	Description      string                `json:"description,omitempty"`
	Resource         *KlingElementResource `json:"resource,omitempty"`
	Tags             []string              `json:"tags,omitempty"`
	ReferenceIDs     []string              `json:"reference_ids,omitempty"`
	VoiceReferenceID string                `json:"voice_reference_id,omitempty"`
	TaskTraceID      string                `json:"taskTraceId,omitempty"`
}

type KlingElementUpdateInput struct {
	AccountID        string                `json:"account_id,omitempty"`
	ElementID        string                `json:"id,omitempty"`
	Name             string                `json:"name,omitempty"`
	Description      string                `json:"description,omitempty"`
	Resource         *KlingElementResource `json:"resource,omitempty"`
	Tags             []string              `json:"tags,omitempty"`
	ReferenceIDs     []string              `json:"reference_ids,omitempty"`
	VoiceReferenceID string                `json:"voice_reference_id,omitempty"`
	TaskTraceID      string                `json:"taskTraceId,omitempty"`
}

type KlingVoiceCreateInput struct {
	AccountID    string         `json:"account_id,omitempty"`
	Name         string         `json:"name,omitempty"`
	Description  string         `json:"description,omitempty"`
	URL          string         `json:"url,omitempty"`
	ReferenceID  string         `json:"reference_id,omitempty"`
	ReferenceIDs []string       `json:"reference_ids,omitempty"`
	Tags         []string       `json:"tags,omitempty"`
	Arguments    map[string]any `json:"arguments,omitempty"`
	TaskTraceID  string         `json:"taskTraceId,omitempty"`
}

type KlingAudioEditInputItem struct {
	Name        string `json:"name"`
	InputType   string `json:"inputType,omitempty"`
	URL         string `json:"url,omitempty"`
	VoiceID     string `json:"voiceId,omitempty"`
	ReferenceID string `json:"reference_id,omitempty"`
}

type KlingAudioEditInput struct {
	AccountID      string                    `json:"account_id,omitempty"`
	IdempotencyKey string                    `json:"idempotency_key,omitempty"`
	Model          string                    `json:"model,omitempty"`
	Prompt         string                    `json:"prompt,omitempty"`
	Arguments      map[string]any            `json:"arguments,omitempty"`
	Inputs         []KlingAudioEditInputItem `json:"inputs,omitempty"`
	ReferenceIDs   []string                  `json:"reference_ids,omitempty"`
	Rationale      string                    `json:"rationale,omitempty"`
	WorkflowSource string                    `json:"workflowSource,omitempty"`
	TaskTraceID    string                    `json:"taskTraceId,omitempty"`
}

type KlingAudioEditOutput struct {
	Provider        string          `json:"provider"`
	AccountID       string          `json:"account_id"`
	Region          string          `json:"region"`
	GenerationID    string          `json:"generation_id"`
	UpstreamJobID   string          `json:"upstream_job_id"`
	TaskTraceID     string          `json:"task_trace_id"`
	SubmittedAt     time.Time       `json:"submitted_at"`
	CreditsConsumed *float64        `json:"credits_consumed,omitempty"`
	Result          json.RawMessage `json:"result,omitempty"`
}

// KlingToolsService exposes Kling's account-gated extended Remote MCP creation tools
// across REST (/v1/providers/kling/...) and Difflo's MCP server without polluting domain.JobSpec.
type KlingToolsService interface {
	ListTools(ctx context.Context, accountID string) (KlingToolsListOutput, error)

	ListElements(ctx context.Context, accountID, taskTraceID string) (KlingToolCallOutput, error)
	GetElement(ctx context.Context, accountID, elementID, taskTraceID string) (KlingToolCallOutput, error)
	CreateElement(ctx context.Context, in KlingElementCreateInput) (KlingToolCallOutput, error)
	UpdateElement(ctx context.Context, in KlingElementUpdateInput) (KlingToolCallOutput, error)
	DeleteElement(ctx context.Context, accountID, elementID, taskTraceID string) (KlingToolCallOutput, error)

	ListMotions(ctx context.Context, accountID, taskTraceID string) (KlingToolCallOutput, error)

	ListVoices(ctx context.Context, accountID, taskTraceID string) (KlingToolCallOutput, error)
	CreateVoice(ctx context.Context, in KlingVoiceCreateInput) (KlingToolCallOutput, error)

	SubmitAudioEdit(ctx context.Context, in KlingAudioEditInput) (KlingAudioEditOutput, error)
}

// ParseAudioEditArguments accepts either a JSON object {"k":"v"} or Kling's native [{name, value}] list.
func ParseAudioEditArguments(raw json.RawMessage) (map[string]any, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, nil
	}
	if trimmed[0] == '{' {
		dec := json.NewDecoder(bytes.NewReader(trimmed))
		dec.UseNumber()
		var out map[string]any
		if err := dec.Decode(&out); err != nil {
			return nil, fmt.Errorf("%w: invalid arguments object: %v", ErrInvalidRequest, err)
		}
		var trailing any
		if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
			return nil, fmt.Errorf("%w: unexpected trailing JSON data in arguments", ErrInvalidRequest)
		}
		return out, nil
	}
	if trimmed[0] == '[' {
		var pairs []struct {
			Name  string `json:"name"`
			Value string `json:"value"`
		}
		dec := json.NewDecoder(bytes.NewReader(trimmed))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&pairs); err != nil {
			return nil, fmt.Errorf("%w: invalid arguments array: %v", ErrInvalidRequest, err)
		}
		var trailing any
		if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
			return nil, fmt.Errorf("%w: unexpected trailing JSON data in arguments", ErrInvalidRequest)
		}
		out := make(map[string]any, len(pairs))
		for _, p := range pairs {
			k := strings.TrimSpace(p.Name)
			if k == "" {
				return nil, fmt.Errorf("%w: arguments item name is required", ErrInvalidRequest)
			}
			if _, dup := out[k]; dup {
				return nil, fmt.Errorf("%w: duplicate arguments item %q", ErrInvalidRequest, k)
			}
			out[k] = p.Value
		}
		return out, nil
	}
	return nil, fmt.Errorf("%w: arguments must be an object or array of {name, value}", ErrInvalidRequest)
}

func sanitizeKlingToolsListOutput(out KlingToolsListOutput) KlingToolsListOutput {
	cp := out
	cp.Provider = SanitizeMessage(cp.Provider)
	cp.AccountID = SanitizeMessage(cp.AccountID)
	cp.Region = SanitizeMessage(cp.Region)
	tools := make([]KlingAccountToolView, len(out.Tools))
	for i, t := range out.Tools {
		tools[i] = KlingAccountToolView{
			Name:        SanitizeMessage(t.Name),
			Description: SanitizeMessage(t.Description),
			InputSchema: sanitizeRawJSONBytes(t.InputSchema),
		}
	}
	cp.Tools = tools
	return cp
}

func sanitizeKlingToolCallOutput(out KlingToolCallOutput) KlingToolCallOutput {
	out.Provider = SanitizeMessage(out.Provider)
	out.AccountID = SanitizeMessage(out.AccountID)
	out.Region = SanitizeMessage(out.Region)
	out.Tool = SanitizeMessage(out.Tool)
	out.Result = sanitizeRawJSONBytes(out.Result)
	return out
}

func sanitizeKlingAudioEditOutput(out KlingAudioEditOutput) KlingAudioEditOutput {
	out.Provider = SanitizeMessage(out.Provider)
	out.AccountID = SanitizeMessage(out.AccountID)
	out.Region = SanitizeMessage(out.Region)
	out.GenerationID = SanitizeMessage(out.GenerationID)
	out.UpstreamJobID = SanitizeMessage(out.UpstreamJobID)
	out.TaskTraceID = SanitizeMessage(out.TaskTraceID)
	out.Result = sanitizeRawJSONBytes(out.Result)
	return out
}

func sanitizeRawJSONBytes(raw json.RawMessage) json.RawMessage {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	var node any
	if err := dec.Decode(&node); err != nil {
		return nil
	}
	encoded, err := json.Marshal(sanitizeJSONValue(node))
	if err != nil {
		return nil
	}
	return encoded
}

func sanitizeJSONValue(v any) any {
	switch val := v.(type) {
	case string:
		return SanitizeMessage(val)
	case []any:
		out := make([]any, len(val))
		for i, item := range val {
			out[i] = sanitizeJSONValue(item)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(val))
		for k, item := range val {
			out[SanitizeMessage(k)] = sanitizeJSONValue(item)
		}
		return out
	default:
		return val
	}
}
