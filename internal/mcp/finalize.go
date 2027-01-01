package mcp

import (
	"context"

	"github.com/HuangYuChuh/difflo/internal/gateway"
)

const ToolFinalizeVideoJob = "finalize_video_job"

func finalizeDefinition() ToolDefinition {
	return ToolDefinition{
		Name:        ToolFinalizeVideoJob,
		Description: "Create a paid 1080p final from a completed single Kling 4.5 Preview 480p draft. Only call after the user has reviewed and explicitly approved that draft and its separate charge.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"job_id":  map[string]any{"type": "string", "description": "Local Difflo draft job ID."},
				"confirm": map[string]any{"type": "boolean", "const": true},
			},
			"required":             []string{"job_id", "confirm"},
			"additionalProperties": false,
		},
	}
}

func (s *Server) callFinalizeVideoJob(ctx context.Context, params CallToolParams) (CallToolResult, *RPCError) {
	var args struct {
		JobID   string `json:"job_id"`
		Confirm bool   `json:"confirm"`
	}
	if err := decodeStrictArgs(params.Arguments, &args); err != nil || args.JobID == "" || !args.Confirm {
		return CallToolResult{}, &RPCError{Code: CodeInvalidParams, Message: "expected a local draft job_id and confirm=true for a separate paid generation"}
	}
	rec, err := gateway.ConfirmVideo(ctx, s.jobs, args.JobID, args.Confirm)
	if err != nil {
		return formatServiceToolError(args.JobID, err), nil
	}
	return formatToolResult(rec, false), nil
}
