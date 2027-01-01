package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"strings"
	"time"

	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/gateway"
)

const (
	ToolGenerateImage  = "generate_image"
	ToolSubmitVideoJob = "submit_video_job"
	ToolSubmitAudioJob = "submit_audio_job"
	ToolGetMediaJob    = "get_media_job"
)

type progressEmitter func(params ProgressParams)

func coreToolDefinitions() []ToolDefinition {
	routeModeSchema := map[string]any{
		"type":        "string",
		"description": "Smart routing strategy across pooled accounts.",
		"enum":        []string{"smart_burn", "smart_value", "smart_fast", "order"},
	}
	extraSchema := map[string]any{
		"type":                 "object",
		"description":          "Optional provider-specific parameters such as image_count or video_mode.",
		"additionalProperties": map[string]any{"type": "string"},
	}

	return []ToolDefinition{
		{
			Name:        ToolGenerateImage,
			Description: "Generate an image synchronously while streaming MCP progress notifications until a terminal phase is reached.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"prompt": map[string]any{
						"type":        "string",
						"description": "Text prompt describing the image to generate.",
					},
					"model": map[string]any{
						"type":        "string",
						"description": "Target image model identifier (defaults to 'auto').",
					},
					"n": map[string]any{
						"type":        "integer",
						"minimum":     1,
						"description": "Optional number of images to generate in one job (defaults to 1).",
					},
					"aspect_ratio": map[string]any{
						"type":        "string",
						"description": "Desired aspect ratio such as '1:1', '16:9', or '9:16'.",
					},
					"resolution": map[string]any{
						"type":        "string",
						"description": "Desired resolution such as '1024x1024' or '2k'.",
					},
					"reference_ids": map[string]any{
						"type":        "array",
						"description": "Optional staged reference asset identifiers.",
						"items":       map[string]any{"type": "string"},
					},
					"route_mode": routeModeSchema,
					"allow_relax": map[string]any{
						"type":        "boolean",
						"description": "Allow zero-credit off-peak/relax queue execution.",
					},
					"idempotency_key": map[string]any{
						"type":        "string",
						"description": "Optional client idempotency key.",
					},
					"extra": extraSchema,
				},
				"required":             []string{"prompt"},
				"additionalProperties": false,
			},
		},
		{
			Name:        ToolSubmitVideoJob,
			Description: "Submit an asynchronous video generation job and return job_id immediately without waiting for completion.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"prompt": map[string]any{
						"type":        "string",
						"description": "Text prompt describing the video scene and motion.",
					},
					"model": map[string]any{
						"type":        "string",
						"description": "Target video generation model identifier.",
					},
					"aspect_ratio": map[string]any{
						"type":        "string",
						"description": "Desired aspect ratio such as '16:9' or '9:16'.",
					},
					"resolution": map[string]any{
						"type":        "string",
						"description": "Desired video resolution such as '720p' or '1080p'.",
					},
					"duration_sec": map[string]any{
						"type":        "integer",
						"minimum":     0,
						"description": "Requested video duration in seconds (non-negative).",
					},
					"reference_ids": map[string]any{
						"type":        "array",
						"description": "Optional staged reference asset identifiers.",
						"items":       map[string]any{"type": "string"},
					},
					"route_mode": routeModeSchema,
					"allow_relax": map[string]any{
						"type":        "boolean",
						"description": "Allow zero-credit off-peak/relax queue execution.",
					},
					"idempotency_key": map[string]any{
						"type":        "string",
						"description": "Optional client idempotency key.",
					},
					"extra": extraSchema,
				},
				"required":             []string{"prompt", "model"},
				"additionalProperties": false,
			},
		},
		audioDefinition(routeModeSchema),
		finalizeDefinition(),
		{
			Name:        ToolGetMediaJob,
			Description: "Query the status, progress, media URLs and error of an image, video or audio job.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"job_id": map[string]any{
						"type":        "string",
						"description": "Job identifier returned by an asynchronous submission.",
					},
				},
				"required":             []string{"job_id"},
				"additionalProperties": false,
			},
		},
	}
}

type generateImageArgs struct {
	Prompt         string            `json:"prompt"`
	Model          string            `json:"model,omitempty"`
	N              *int              `json:"n,omitempty"`
	AspectRatio    string            `json:"aspect_ratio,omitempty"`
	Resolution     string            `json:"resolution,omitempty"`
	ReferenceIDs   []string          `json:"reference_ids,omitempty"`
	RouteMode      domain.RouteMode  `json:"route_mode,omitempty"`
	AllowRelax     bool              `json:"allow_relax,omitempty"`
	IdempotencyKey string            `json:"idempotency_key,omitempty"`
	Extra          map[string]string `json:"extra,omitempty"`
}

type submitVideoArgs struct {
	Prompt         string            `json:"prompt"`
	Model          string            `json:"model"`
	AspectRatio    string            `json:"aspect_ratio,omitempty"`
	Resolution     string            `json:"resolution,omitempty"`
	DurationSec    int               `json:"duration_sec,omitempty"`
	ReferenceIDs   []string          `json:"reference_ids,omitempty"`
	RouteMode      domain.RouteMode  `json:"route_mode,omitempty"`
	AllowRelax     bool              `json:"allow_relax,omitempty"`
	IdempotencyKey string            `json:"idempotency_key,omitempty"`
	Extra          map[string]string `json:"extra,omitempty"`
}

type getMediaJobArgs struct {
	JobID string `json:"job_id"`
}

type GenerateImageOutput struct {
	JobID      string                   `json:"job_id"`
	Kind       domain.MediaKind         `json:"kind"`
	Model      string                   `json:"model"`
	Provider   string                   `json:"provider"`
	AccountID  string                   `json:"account_id"`
	Phase      domain.JobPhase          `json:"phase"`
	Progress   int                      `json:"progress"`
	Message    string                   `json:"message,omitempty"`
	MediaURLs  []string                 `json:"media_urls"`
	Assets     []gateway.MediaAsset     `json:"assets,omitempty"`
	Accounting *domain.CreditAccounting `json:"accounting,omitempty"`
	Error      *gateway.JobError        `json:"error,omitempty"`
}

type SubmitVideoOutput = SubmitJobOutput

type SubmitJobOutput struct {
	JobID     string           `json:"job_id"`
	Kind      domain.MediaKind `json:"kind"`
	Model     string           `json:"model"`
	Provider  string           `json:"provider"`
	AccountID string           `json:"account_id"`
	Phase     domain.JobPhase  `json:"phase"`
	CreatedAt time.Time        `json:"created_at"`
}

type ToolErrorOutput struct {
	JobID string           `json:"job_id,omitempty"`
	Error gateway.JobError `json:"error"`
}

func decodeStrictArgs(raw json.RawMessage, dst any) error {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		trimmed = []byte("{}")
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return errors.New("unexpected trailing data in arguments")
	}
	return nil
}

func formatToolResult(structured any, isError bool) CallToolResult {
	encoded, err := json.Marshal(structured)
	text := string(encoded)
	if err != nil {
		text = `{"error":{"code":"encode_error","message":"failed to marshal tool output"}}`
		isError = true
	}
	return CallToolResult{
		Content: []TextContent{
			{
				Type: "text",
				Text: text,
			},
		},
		StructuredContent: structured,
		IsError:           isError,
	}
}

func formatServiceToolError(jobID string, err error) CallToolResult {
	code := "internal_error"
	msg := "internal server error"
	retryable := false
	switch {
	case errors.Is(err, gateway.ErrJobNotFound):
		code = "job_not_found"
		msg = gateway.SanitizeMessage(err.Error())
	case errors.Is(err, gateway.ErrInvalidRequest):
		code = "invalid_request"
		msg = gateway.SanitizeMessage(err.Error())
	case errors.Is(err, gateway.ErrServiceUnavailable):
		code = "service_unavailable"
		msg = gateway.SanitizeMessage(err.Error())
		retryable = true
	case errors.Is(err, context.DeadlineExceeded):
		code = "timeout"
		msg = "operation timed out"
		retryable = true
	case errors.Is(err, context.Canceled):
		code = "canceled"
		msg = "operation canceled"
	default:
		log.Printf("difflo mcp tool internal service error: %s", gateway.SanitizeMessage(err.Error()))
	}
	return formatToolResult(ToolErrorOutput{
		JobID: jobID,
		Error: gateway.JobError{
			Code:      code,
			Message:   msg,
			Retryable: retryable,
		},
	}, true)
}

func resolveProgressToken(meta map[string]json.RawMessage, fallback string) (any, error) {
	if len(meta) == 0 {
		return fallback, nil
	}
	rawToken, exists := meta["progressToken"]
	if !exists || len(bytes.TrimSpace(rawToken)) == 0 {
		return fallback, nil
	}
	trimmed := bytes.TrimSpace(rawToken)
	if bytes.Equal(trimmed, []byte("null")) {
		return fallback, nil
	}
	switch trimmed[0] {
	case '"':
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil || s == "" {
			return nil, errors.New("progressToken string must be valid and non-empty")
		}
		return s, nil
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		var num json.Number
		dec := json.NewDecoder(bytes.NewReader(trimmed))
		dec.UseNumber()
		if err := dec.Decode(&num); err != nil {
			return nil, errors.New("invalid numeric progressToken")
		}
		var extra any
		if dec.Decode(&extra) == nil {
			return nil, errors.New("invalid trailing tokens in progressToken")
		}
		return num, nil
	default:
		return nil, errors.New("progressToken must be a string or number")
	}
}

func (s *Server) executeToolCall(ctx context.Context, params CallToolParams, emit progressEmitter) (CallToolResult, *RPCError) {
	switch params.Name {
	case ToolGenerateImage:
		return s.callGenerateImage(ctx, params, emit)
	case ToolSubmitVideoJob:
		return s.callSubmitVideoJob(ctx, params)
	case ToolSubmitAudioJob:
		return s.callSubmitAudioJob(ctx, params)
	case ToolFinalizeVideoJob:
		return s.callFinalizeVideoJob(ctx, params)
	case ToolGetMediaJob:
		return s.callGetMediaJob(ctx, params)
	default:
		if res, rpcErr, handled := s.executeKlingToolCall(ctx, params); handled {
			return res, rpcErr
		}
		return CallToolResult{}, &RPCError{
			Code:    CodeInvalidParams,
			Message: fmt.Sprintf("unknown tool: %q", params.Name),
		}
	}
}

func (s *Server) callGenerateImage(ctx context.Context, params CallToolParams, emit progressEmitter) (CallToolResult, *RPCError) {
	var args generateImageArgs
	if err := decodeStrictArgs(params.Arguments, &args); err != nil {
		return CallToolResult{}, &RPCError{
			Code:    CodeInvalidParams,
			Message: fmt.Sprintf("invalid generate_image arguments: %v", err),
		}
	}
	if strings.TrimSpace(args.Prompt) == "" {
		return CallToolResult{}, &RPCError{
			Code:    CodeInvalidParams,
			Message: "prompt is required",
		}
	}
	var count int
	if args.N != nil {
		if *args.N < 1 {
			return CallToolResult{}, &RPCError{
				Code:    CodeInvalidParams,
				Message: "n must be at least 1",
			}
		}
		count = *args.N
	}

	routeMode := args.RouteMode
	if routeMode == "" {
		routeMode = domain.RouteSmartBurn
	} else if !gateway.IsValidRouteMode(routeMode) {
		return CallToolResult{}, &RPCError{
			Code:    CodeInvalidParams,
			Message: "route_mode must be one of smart_burn, smart_value, smart_fast, order",
		}
	}

	if _, err := resolveProgressToken(params.Meta, "pending"); err != nil {
		return CallToolResult{}, &RPCError{
			Code:    CodeInvalidParams,
			Message: err.Error(),
		}
	}

	if s.jobs == nil {
		return formatServiceToolError("", gateway.ErrServiceUnavailable), nil
	}

	model := strings.TrimSpace(args.Model)
	if model == "" {
		model = "auto"
	}

	spec := domain.JobSpec{
		IdempotencyKey: strings.TrimSpace(args.IdempotencyKey),
		Kind:           domain.MediaImage,
		Model:          model,
		Prompt:         args.Prompt,
		N:              count,
		AspectRatio:    strings.TrimSpace(args.AspectRatio),
		Resolution:     strings.TrimSpace(args.Resolution),
		ReferenceIDs:   args.ReferenceIDs,
		RouteMode:      routeMode,
		AllowRelax:     args.AllowRelax,
		Extra:          maps.Clone(args.Extra),
	}

	execCtx := ctx
	var cancel context.CancelFunc
	if s.imageTimeout > 0 {
		execCtx, cancel = context.WithTimeout(ctx, s.imageTimeout)
		defer cancel()
	}

	submitted, err := s.jobs.SubmitJob(gateway.WithRequestSource(execCtx, "mcp"), spec)
	if err != nil {
		return formatServiceToolError("", err), nil
	}
	if submitted == nil || strings.TrimSpace(submitted.JobID) == "" {
		return formatServiceToolError("", errors.New("job service returned empty job record")), nil
	}

	token, _ := resolveProgressToken(params.Meta, "job:"+submitted.JobID)

	lastProgress := -1
	finalRec, err := gateway.AwaitJob(execCtx, s.jobs, submitted, func(ev gateway.JobEvent) {
		if emit == nil {
			return
		}
		pct := gateway.ClampProgress(ev.Progress)
		if ev.Phase == domain.PhaseSucceeded {
			pct = 100
		}
		if pct < lastProgress {
			pct = lastProgress
		}
		lastProgress = pct

		msg := strings.TrimSpace(ev.Message)
		if msg == "" {
			msg = string(ev.Phase)
		}
		emit(ProgressParams{
			ProgressToken: token,
			Progress:      pct,
			Total:         100,
			Message:       gateway.SanitizeMessage(msg),
		})
	})
	if err != nil {
		return formatServiceToolError(submitted.JobID, err), nil
	}

	resolvedKind := finalRec.Kind
	if resolvedKind == "" {
		resolvedKind = spec.Kind
	}
	resolvedModel := finalRec.Model
	if resolvedModel == "" {
		resolvedModel = spec.Model
	}

	urls := extractMediaURLs(finalRec)
	out := GenerateImageOutput{
		JobID:      finalRec.JobID,
		Kind:       resolvedKind,
		Model:      resolvedModel,
		Provider:   finalRec.Provider,
		AccountID:  finalRec.AccountID,
		Phase:      finalRec.Phase,
		Progress:   gateway.ClampProgress(finalRec.Progress),
		Message:    finalRec.Message,
		MediaURLs:  urls,
		Assets:     finalRec.Assets,
		Accounting: finalRec.Accounting.Clone(),
		Error:      finalRec.Error,
	}

	if finalRec.Phase != domain.PhaseSucceeded {
		if out.Error == nil {
			code := "job_failed"
			if finalRec.Phase == domain.PhaseCanceled {
				code = "job_canceled"
			}
			msg := finalRec.Message
			if msg == "" {
				msg = fmt.Sprintf("image generation finished in %s phase", finalRec.Phase)
			}
			out.Error = &gateway.JobError{
				Code:      code,
				Message:   gateway.SanitizeMessage(msg),
				Retryable: false,
			}
		}
		return formatToolResult(out, true), nil
	}

	if len(out.MediaURLs) == 0 {
		out.Error = &gateway.JobError{
			Code:      "empty_media_output",
			Message:   "image generation succeeded without media output URLs",
			Retryable: false,
		}
		return formatToolResult(out, true), nil
	}

	return formatToolResult(out, false), nil
}

func (s *Server) callSubmitVideoJob(ctx context.Context, params CallToolParams) (CallToolResult, *RPCError) {
	var args submitVideoArgs
	if err := decodeStrictArgs(params.Arguments, &args); err != nil {
		return CallToolResult{}, &RPCError{
			Code:    CodeInvalidParams,
			Message: fmt.Sprintf("invalid submit_video_job arguments: %v", err),
		}
	}
	if strings.TrimSpace(args.Prompt) == "" {
		return CallToolResult{}, &RPCError{
			Code:    CodeInvalidParams,
			Message: "prompt is required",
		}
	}
	model := strings.TrimSpace(args.Model)
	if model == "" {
		return CallToolResult{}, &RPCError{
			Code:    CodeInvalidParams,
			Message: "model is required",
		}
	}
	if args.DurationSec < 0 {
		return CallToolResult{}, &RPCError{
			Code:    CodeInvalidParams,
			Message: "duration_sec cannot be negative",
		}
	}

	routeMode := args.RouteMode
	if routeMode == "" {
		routeMode = domain.RouteSmartBurn
	} else if !gateway.IsValidRouteMode(routeMode) {
		return CallToolResult{}, &RPCError{
			Code:    CodeInvalidParams,
			Message: "route_mode must be one of smart_burn, smart_value, smart_fast, order",
		}
	}

	spec := domain.JobSpec{
		IdempotencyKey: strings.TrimSpace(args.IdempotencyKey),
		Kind:           domain.MediaVideo,
		Model:          model,
		Prompt:         args.Prompt,
		AspectRatio:    strings.TrimSpace(args.AspectRatio),
		Resolution:     strings.TrimSpace(args.Resolution),
		DurationSec:    args.DurationSec,
		ReferenceIDs:   args.ReferenceIDs,
		RouteMode:      routeMode,
		AllowRelax:     args.AllowRelax,
		Extra:          maps.Clone(args.Extra),
	}
	return s.submitAsync(ctx, spec)
}

func (s *Server) submitAsync(ctx context.Context, spec domain.JobSpec) (CallToolResult, *RPCError) {
	if s.jobs == nil {
		return formatServiceToolError("", gateway.ErrServiceUnavailable), nil
	}
	rec, err := s.jobs.SubmitJob(gateway.WithRequestSource(ctx, "mcp"), spec)
	if err != nil {
		return formatServiceToolError("", err), nil
	}
	if rec == nil || strings.TrimSpace(rec.JobID) == "" {
		return formatServiceToolError("", errors.New("job service returned empty job record")), nil
	}

	clean := gateway.CloneJobRecord(rec)
	createdAt := clean.CreatedAt
	if createdAt.IsZero() {
		createdAt = time.Now().UTC()
	}
	resolvedModel := clean.Model
	if resolvedModel == "" {
		resolvedModel = spec.Model
	}

	out := SubmitJobOutput{
		JobID:     clean.JobID,
		Kind:      spec.Kind,
		Model:     resolvedModel,
		Provider:  clean.Provider,
		AccountID: clean.AccountID,
		Phase:     clean.Phase,
		CreatedAt: createdAt,
	}
	return formatToolResult(out, false), nil
}

func (s *Server) callGetMediaJob(ctx context.Context, params CallToolParams) (CallToolResult, *RPCError) {
	var args getMediaJobArgs
	if err := decodeStrictArgs(params.Arguments, &args); err != nil {
		return CallToolResult{}, &RPCError{
			Code:    CodeInvalidParams,
			Message: fmt.Sprintf("invalid get_media_job arguments: %v", err),
		}
	}
	jobID := strings.TrimSpace(args.JobID)
	if jobID == "" {
		return CallToolResult{}, &RPCError{
			Code:    CodeInvalidParams,
			Message: "job_id is required",
		}
	}

	if s.jobs == nil {
		return formatServiceToolError(jobID, gateway.ErrServiceUnavailable), nil
	}

	rec, err := s.jobs.GetJob(ctx, jobID)
	if err != nil {
		return formatServiceToolError(jobID, err), nil
	}
	if rec == nil {
		return formatServiceToolError(jobID, gateway.ErrJobNotFound), nil
	}

	clean := gateway.CloneJobRecord(rec)
	if len(clean.MediaURLs) == 0 {
		clean.MediaURLs = extractMediaURLs(clean)
	}
	return formatToolResult(clean, false), nil
}

func extractMediaURLs(rec *gateway.JobRecord) []string {
	out := make([]string, 0)
	if rec == nil {
		return out
	}
	for _, u := range rec.MediaURLs {
		trimmed := strings.TrimSpace(u)
		if trimmed != "" {
			out = append(out, trimmed)
		}
	}
	if len(out) > 0 {
		return out
	}
	for _, a := range rec.Assets {
		trimmed := strings.TrimSpace(a.URL)
		if trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}
