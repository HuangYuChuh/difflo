package mcp

import (
	"context"
	"strings"

	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/gateway"
)

func audioDefinition(routes map[string]any) ToolDefinition {
	return ToolDefinition{
		Name:        ToolSubmitAudioJob,
		Description: "Submit one text-to-audio job on a supported account. May spend credits. Use get_media_job to read the result.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"prompt":          map[string]any{"type": "string", "minLength": 1},
				"model":           map[string]any{"type": "string", "minLength": 1},
				"mode":            map[string]any{"type": "string", "enum": []string{"fast", "pro"}, "default": "fast"},
				"route_mode":      routes,
				"idempotency_key": map[string]any{"type": "string"},
			},
			"required":             []string{"model", "prompt"},
			"additionalProperties": false,
		},
	}
}

func (s *Server) callSubmitAudioJob(ctx context.Context, params CallToolParams) (CallToolResult, *RPCError) {
	var args struct {
		Prompt string           `json:"prompt"`
		Model  string           `json:"model"`
		Mode   string           `json:"mode"`
		Route  domain.RouteMode `json:"route_mode"`
		Key    string           `json:"idempotency_key"`
	}
	if err := decodeStrictArgs(params.Arguments, &args); err != nil {
		return CallToolResult{}, &RPCError{Code: CodeInvalidParams, Message: "invalid submit_audio_job arguments"}
	}
	if args.Route == "" {
		args.Route = domain.RouteSmartBurn
	}
	if !gateway.IsValidRouteMode(args.Route) {
		return CallToolResult{}, &RPCError{Code: CodeInvalidParams, Message: "invalid route_mode"}
	}
	spec := domain.JobSpec{
		Kind: domain.MediaAudio, Prompt: args.Prompt, Model: strings.TrimSpace(args.Model),
		IdempotencyKey: strings.TrimSpace(args.Key), RouteMode: args.Route,
	}
	if args.Mode != "" {
		spec.Extra = map[string]string{"mode": args.Mode}
	}
	if err := spec.ValidateAudio(); err != nil {
		return CallToolResult{}, &RPCError{Code: CodeInvalidParams, Message: err.Error()}
	}
	return s.submitAsync(ctx, spec)
}
