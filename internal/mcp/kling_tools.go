package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/HuangYuChuh/difflo/internal/gateway"
)

const (
	ToolElementList       = "element_list"
	ToolElementGet        = "element_get"
	ToolElementCreate     = "element_create"
	ToolElementUpdate     = "element_update"
	ToolElementDelete     = "element_delete"
	ToolMotionLibraryList = "motion_library_list"
	ToolVoiceList         = "voice_list"
	ToolVoiceCreate       = "voice_create"
	ToolAudioEdit         = "audio_edit"
)

// WithKlingToolsService enables Kling's 9 extended creation MCP tools on stdio and Streamable HTTP transports.
func WithKlingToolsService(svc gateway.KlingToolsService) Option {
	return func(s *Server) {
		s.klingTools = svc
	}
}

func (s *Server) toolDefinitions() []ToolDefinition {
	base := coreToolDefinitions()
	if s == nil || s.klingTools == nil {
		return base
	}
	return append(base, klingToolDefinitions()...)
}

func klingToolDefinitions() []ToolDefinition {
	accountProp := map[string]any{
		"type":        "string",
		"description": "Optional Kling account_id. Auto-selected when exactly one enabled Kling account exists; required when multiple enabled accounts exist.",
	}
	traceProp := map[string]any{
		"type":        "string",
		"description": "Optional RFC 4122 UUIDv7 identifier grouping consecutive operations under one task intent.",
	}
	refIDsProp := map[string]any{
		"type":        "array",
		"items":       map[string]any{"type": "string"},
		"description": "Optional staged Difflo reference asset identifiers uploaded via Kling file_upload.",
	}
	secondarySchema := map[string]any{
		"type": "array",
		"items": map[string]any{
			"type": "object",
			"properties": map[string]any{
				"inputType": map[string]any{"type": "string", "description": "Literal \"URL\" for media or \"VOICE_ID\" for a saved voice asset."},
				"name":      map[string]any{"type": "string"},
				"url":       map[string]any{"type": "string"},
				"voiceId":   map[string]any{"type": "string"},
			},
			"required": []string{"inputType", "name"},
		},
	}
	elementResourceSchema := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"cover":     map[string]any{"type": "string"},
			"secondary": secondarySchema,
			"video":     map[string]any{"type": "string"},
			"voice":     map[string]any{"type": "string"},
		},
		"description": "Subject media resource: either video URL or cover URL plus up to 3 secondary items, with optional voice .mp3 URL.",
	}

	return []ToolDefinition{
		{
			Name:        ToolElementList,
			Description: "List saved subjects/elements in the Kling account's element library.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"account_id":  accountProp,
					"taskTraceId": traceProp,
				},
				"additionalProperties": false,
			},
		},
		{
			Name:        ToolElementGet,
			Description: "Fetch one subject/element by id from the Kling account's element library.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"account_id":  accountProp,
					"id":          map[string]any{"type": "string", "description": "Element id."},
					"taskTraceId": traceProp,
				},
				"required":             []string{"id"},
				"additionalProperties": false,
			},
		},
		{
			Name:        ToolElementCreate,
			Description: "Create a subject/element in the Kling account's element library using staged reference_ids or validated HTTPS media URLs.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"account_id":         accountProp,
					"name":               map[string]any{"type": "string", "description": "Element name."},
					"description":        map[string]any{"type": "string", "description": "Element description."},
					"resource":           elementResourceSchema,
					"tags":               map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
					"reference_ids":      refIDsProp,
					"voice_reference_id": map[string]any{"type": "string", "description": "Optional staged audio asset identifier for element voice."},
					"taskTraceId":        traceProp,
				},
				"required":             []string{"name"},
				"additionalProperties": false,
			},
		},
		{
			Name:        ToolElementUpdate,
			Description: "Update an existing subject/element in the Kling account's element library.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"account_id":         accountProp,
					"id":                 map[string]any{"type": "string", "description": "Element id to update."},
					"name":               map[string]any{"type": "string", "description": "Element name."},
					"description":        map[string]any{"type": "string", "description": "Element description."},
					"resource":           elementResourceSchema,
					"tags":               map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
					"reference_ids":      refIDsProp,
					"voice_reference_id": map[string]any{"type": "string", "description": "Optional staged audio asset identifier for element voice."},
					"taskTraceId":        traceProp,
				},
				"required":             []string{"id"},
				"additionalProperties": false,
			},
		},
		{
			Name:        ToolElementDelete,
			Description: "Delete an element by id from the Kling account's element library.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"account_id":  accountProp,
					"id":          map[string]any{"type": "string", "description": "Element id to delete."},
					"taskTraceId": traceProp,
				},
				"required":             []string{"id"},
				"additionalProperties": false,
			},
		},
		{
			Name:        ToolMotionLibraryList,
			Description: "List preset motion templates available in the Kling account's motion library.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"account_id":  accountProp,
					"taskTraceId": traceProp,
				},
				"additionalProperties": false,
			},
		},
		{
			Name:        ToolVoiceList,
			Description: "List voice assets available on an account-gated Kling account exposing voice_list.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"account_id":  accountProp,
					"taskTraceId": traceProp,
				},
				"additionalProperties": false,
			},
		},
		{
			Name:        ToolVoiceCreate,
			Description: "Create a custom voice asset on an account-gated Kling account exposing voice_create.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"account_id":    accountProp,
					"name":          map[string]any{"type": "string", "description": "Voice display name."},
					"description":   map[string]any{"type": "string", "description": "Optional voice description."},
					"url":           map[string]any{"type": "string", "description": "Optional trusted HTTPS audio URL."},
					"reference_id":  map[string]any{"type": "string", "description": "Optional staged Difflo audio asset identifier."},
					"reference_ids": refIDsProp,
					"tags":          map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
					"arguments":     map[string]any{"type": "object", "description": "Optional upstream schema-defined arguments."},
					"taskTraceId":   traceProp,
				},
				"additionalProperties": false,
			},
		},
		{
			Name:        ToolAudioEdit,
			Description: "Submit an account-gated Kling audio_edit request with strict anti-double-deduction protection.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"account_id":      accountProp,
					"idempotency_key": map[string]any{"type": "string", "description": "Optional client idempotency key preventing duplicate charges."},
					"model":           map[string]any{"type": "string", "description": "Optional Kling audio edit model identifier."},
					"prompt":          map[string]any{"type": "string", "description": "Optional edit prompt or instruction."},
					"arguments":       map[string]any{"description": "Optional parameters object or [{name, value}] array."},
					"inputs": map[string]any{
						"type": "array",
						"items": map[string]any{
							"type": "object",
							"properties": map[string]any{
								"name":         map[string]any{"type": "string"},
								"inputType":    map[string]any{"type": "string"},
								"url":          map[string]any{"type": "string"},
								"voiceId":      map[string]any{"type": "string"},
								"reference_id": map[string]any{"type": "string"},
							},
							"required": []string{"name"},
						},
					},
					"reference_ids":  refIDsProp,
					"rationale":      map[string]any{"type": "string"},
					"workflowSource": map[string]any{"type": "string"},
					"taskTraceId":    traceProp,
				},
				"additionalProperties": false,
			},
		},
	}
}

func (s *Server) executeKlingToolCall(ctx context.Context, params CallToolParams) (CallToolResult, *RPCError, bool) {
	if s == nil || s.klingTools == nil {
		return CallToolResult{}, nil, false
	}
	mcpCtx := gateway.WithRequestSource(ctx, "mcp")

	switch params.Name {
	case ToolElementList:
		var args struct {
			AccountID   string `json:"account_id,omitempty"`
			TaskTraceID string `json:"taskTraceId,omitempty"`
		}
		if err := decodeStrictArgs(params.Arguments, &args); err != nil {
			return CallToolResult{}, invalidKlingToolArgs(params.Name, err), true
		}
		out, err := s.klingTools.ListElements(mcpCtx, args.AccountID, args.TaskTraceID)
		return formatKlingToolOutcome(out, err), nil, true

	case ToolElementGet:
		var args struct {
			AccountID   string `json:"account_id,omitempty"`
			ID          string `json:"id"`
			TaskTraceID string `json:"taskTraceId,omitempty"`
		}
		if err := decodeStrictArgs(params.Arguments, &args); err != nil {
			return CallToolResult{}, invalidKlingToolArgs(params.Name, err), true
		}
		if strings.TrimSpace(args.ID) == "" {
			return CallToolResult{}, &RPCError{Code: CodeInvalidParams, Message: "id is required"}, true
		}
		out, err := s.klingTools.GetElement(mcpCtx, args.AccountID, args.ID, args.TaskTraceID)
		return formatKlingToolOutcome(out, err), nil, true

	case ToolElementCreate:
		var args gateway.KlingElementCreateInput
		if err := decodeStrictArgs(params.Arguments, &args); err != nil {
			return CallToolResult{}, invalidKlingToolArgs(params.Name, err), true
		}
		if strings.TrimSpace(args.Name) == "" {
			return CallToolResult{}, &RPCError{Code: CodeInvalidParams, Message: "name is required"}, true
		}
		out, err := s.klingTools.CreateElement(mcpCtx, args)
		return formatKlingToolOutcome(out, err), nil, true

	case ToolElementUpdate:
		var args gateway.KlingElementUpdateInput
		if err := decodeStrictArgs(params.Arguments, &args); err != nil {
			return CallToolResult{}, invalidKlingToolArgs(params.Name, err), true
		}
		if strings.TrimSpace(args.ElementID) == "" {
			return CallToolResult{}, &RPCError{Code: CodeInvalidParams, Message: "id is required"}, true
		}
		out, err := s.klingTools.UpdateElement(mcpCtx, args)
		return formatKlingToolOutcome(out, err), nil, true

	case ToolElementDelete:
		var args struct {
			AccountID   string `json:"account_id,omitempty"`
			ID          string `json:"id"`
			TaskTraceID string `json:"taskTraceId,omitempty"`
		}
		if err := decodeStrictArgs(params.Arguments, &args); err != nil {
			return CallToolResult{}, invalidKlingToolArgs(params.Name, err), true
		}
		if strings.TrimSpace(args.ID) == "" {
			return CallToolResult{}, &RPCError{Code: CodeInvalidParams, Message: "id is required"}, true
		}
		out, err := s.klingTools.DeleteElement(mcpCtx, args.AccountID, args.ID, args.TaskTraceID)
		return formatKlingToolOutcome(out, err), nil, true

	case ToolMotionLibraryList:
		var args struct {
			AccountID   string `json:"account_id,omitempty"`
			TaskTraceID string `json:"taskTraceId,omitempty"`
		}
		if err := decodeStrictArgs(params.Arguments, &args); err != nil {
			return CallToolResult{}, invalidKlingToolArgs(params.Name, err), true
		}
		out, err := s.klingTools.ListMotions(mcpCtx, args.AccountID, args.TaskTraceID)
		return formatKlingToolOutcome(out, err), nil, true

	case ToolVoiceList:
		var args struct {
			AccountID   string `json:"account_id,omitempty"`
			TaskTraceID string `json:"taskTraceId,omitempty"`
		}
		if err := decodeStrictArgs(params.Arguments, &args); err != nil {
			return CallToolResult{}, invalidKlingToolArgs(params.Name, err), true
		}
		out, err := s.klingTools.ListVoices(mcpCtx, args.AccountID, args.TaskTraceID)
		return formatKlingToolOutcome(out, err), nil, true

	case ToolVoiceCreate:
		var args gateway.KlingVoiceCreateInput
		if err := decodeStrictArgs(params.Arguments, &args); err != nil {
			return CallToolResult{}, invalidKlingToolArgs(params.Name, err), true
		}
		out, err := s.klingTools.CreateVoice(mcpCtx, args)
		return formatKlingToolOutcome(out, err), nil, true

	case ToolAudioEdit:
		var rawArgs struct {
			AccountID      string                            `json:"account_id,omitempty"`
			IdempotencyKey string                            `json:"idempotency_key,omitempty"`
			Model          string                            `json:"model,omitempty"`
			Prompt         string                            `json:"prompt,omitempty"`
			Arguments      json.RawMessage                   `json:"arguments,omitempty"`
			Inputs         []gateway.KlingAudioEditInputItem `json:"inputs,omitempty"`
			ReferenceIDs   []string                          `json:"reference_ids,omitempty"`
			Rationale      string                            `json:"rationale,omitempty"`
			WorkflowSource string                            `json:"workflowSource,omitempty"`
			TaskTraceID    string                            `json:"taskTraceId,omitempty"`
		}
		if err := decodeStrictArgs(params.Arguments, &rawArgs); err != nil {
			return CallToolResult{}, invalidKlingToolArgs(params.Name, err), true
		}
		parsedArgs, err := gateway.ParseAudioEditArguments(rawArgs.Arguments)
		if err != nil {
			return CallToolResult{}, invalidKlingToolArgs(params.Name, err), true
		}
		out, err := s.klingTools.SubmitAudioEdit(mcpCtx, gateway.KlingAudioEditInput{
			AccountID:      rawArgs.AccountID,
			IdempotencyKey: rawArgs.IdempotencyKey,
			Model:          rawArgs.Model,
			Prompt:         rawArgs.Prompt,
			Arguments:      parsedArgs,
			Inputs:         rawArgs.Inputs,
			ReferenceIDs:   rawArgs.ReferenceIDs,
			Rationale:      rawArgs.Rationale,
			WorkflowSource: rawArgs.WorkflowSource,
			TaskTraceID:    rawArgs.TaskTraceID,
		})
		if err != nil {
			return formatKlingToolError(err), nil, true
		}
		return formatToolResult(out, false), nil, true

	default:
		return CallToolResult{}, nil, false
	}
}

func invalidKlingToolArgs(tool string, err error) *RPCError {
	return &RPCError{
		Code:    CodeInvalidParams,
		Message: fmt.Sprintf("invalid %s arguments: %s", tool, gateway.SanitizeMessage(err.Error())),
	}
}

func formatKlingToolOutcome(out gateway.KlingToolCallOutput, err error) CallToolResult {
	if err != nil {
		return formatKlingToolError(err)
	}
	return formatToolResult(out, false)
}

func formatKlingToolError(err error) CallToolResult {
	code := "upstream_error"
	retryable := false
	msg := gateway.SanitizeMessage(err.Error())
	switch {
	case errors.Is(err, gateway.ErrInvalidRequest):
		code = "invalid_request"
	case errors.Is(err, gateway.ErrKlingToolUnavailable):
		code = "tool_unavailable"
	case errors.Is(err, gateway.ErrKlingAuthorizationRequired):
		code = "authorization_required"
	case errors.Is(err, gateway.ErrKlingNotFound), errors.Is(err, gateway.ErrKlingAccountNotFound):
		code = "not_found"
	case errors.Is(err, gateway.ErrKlingSubmitUncertain):
		code = "submit_uncertain"
		retryable = false
	case errors.Is(err, gateway.ErrServiceUnavailable):
		code = "service_unavailable"
		retryable = true
	case errors.Is(err, context.Canceled):
		code = "canceled"
	}
	return formatToolResult(ToolErrorOutput{
		Error: gateway.JobError{
			Code:      code,
			Message:   msg,
			Retryable: retryable,
		},
	}, true)
}
