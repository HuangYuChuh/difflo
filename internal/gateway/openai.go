package gateway

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

type openAIImageRequest struct {
	Prompt         string           `json:"prompt"`
	Model          string           `json:"model,omitempty"`
	Size           string           `json:"size,omitempty"`
	AspectRatio    string           `json:"aspect_ratio,omitempty"`
	Resolution     string           `json:"resolution,omitempty"`
	N              *int             `json:"n,omitempty"`
	ResponseFormat string           `json:"response_format,omitempty"`
	Quality        string           `json:"quality,omitempty"`
	Style          string           `json:"style,omitempty"`
	User           string           `json:"user,omitempty"`
	RouteMode      domain.RouteMode `json:"route_mode,omitempty"`
	AllowRelax     bool             `json:"allow_relax,omitempty"`
	ReferenceIDs   []string         `json:"reference_ids,omitempty"`
	IdempotencyKey string           `json:"idempotency_key,omitempty"`
}

type openAIImageData struct {
	URL           string `json:"url"`
	RevisedPrompt string `json:"revised_prompt,omitempty"`
}

type openAIImageResponse struct {
	Created int64             `json:"created"`
	Data    []openAIImageData `json:"data"`
}

type openAIErrorDetail struct {
	Message string `json:"message"`
	Type    string `json:"type"`
	Code    string `json:"code"`
	JobID   string `json:"job_id,omitempty"`
}

type openAIErrorResponse struct {
	Error openAIErrorDetail `json:"error"`
	JobID string            `json:"job_id,omitempty"`
}

func (s *Server) handleOpenAIImagesGenerations(w http.ResponseWriter, r *http.Request) {
	if s.jobs == nil {
		writeOpenAIError(w, http.StatusServiceUnavailable, "server_error", "service_unavailable", "job service is not configured", "")
		return
	}

	var req openAIImageRequest
	if err := decodeJSONBody(w, r, s.maxBodyBytes, &req, false); err != nil {
		if errors.Is(err, errPayloadTooLarge) {
			writeOpenAIError(w, http.StatusRequestEntityTooLarge, "invalid_request_error", "request_too_large", err.Error(), "")
			return
		}
		writeOpenAIError(w, http.StatusBadRequest, "invalid_request_error", "invalid_json", err.Error(), "")
		return
	}

	if strings.TrimSpace(req.Prompt) == "" {
		writeOpenAIError(w, http.StatusBadRequest, "invalid_request_error", "invalid_prompt", "prompt is required", "")
		return
	}
	count := 1
	if req.N != nil {
		if *req.N < 1 || *req.N > 10 {
			writeOpenAIError(w, http.StatusBadRequest, "invalid_request_error", "invalid_n", "n must be between 1 and 10", "")
			return
		}
		count = *req.N
	}
	if rf := strings.TrimSpace(req.ResponseFormat); rf != "" && rf != "url" {
		writeOpenAIError(w, http.StatusBadRequest, "invalid_request_error", "unsupported_response_format", "only response_format 'url' is supported", "")
		return
	}

	routeMode := req.RouteMode
	if routeMode == "" {
		routeMode = domain.RouteSmartBurn
	} else if !IsValidRouteMode(routeMode) {
		writeOpenAIError(w, http.StatusBadRequest, "invalid_request_error", "invalid_route_mode", "route_mode must be one of smart_burn, smart_value, smart_fast, order", "")
		return
	}

	aspectRatio, resolution, err := parseOpenAISize(req.Size, req.AspectRatio, req.Resolution)
	if err != nil {
		writeOpenAIError(w, http.StatusBadRequest, "invalid_request_error", "invalid_size", err.Error(), "")
		return
	}

	model := strings.TrimSpace(req.Model)
	if model == "" {
		model = "auto"
	}

	idempKey := strings.TrimSpace(req.IdempotencyKey)
	if idempKey == "" {
		idempKey = strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	}

	extra := make(map[string]string)
	if q := strings.TrimSpace(req.Quality); q != "" {
		extra["quality"] = q
	}
	if st := strings.TrimSpace(req.Style); st != "" {
		extra["style"] = st
	}
	if u := strings.TrimSpace(req.User); u != "" {
		extra["user"] = u
	}
	if len(extra) == 0 {
		extra = nil
	}

	var explicitN int
	if req.N != nil {
		explicitN = count
	}

	spec := domain.JobSpec{
		IdempotencyKey: idempKey,
		Kind:           domain.MediaImage,
		Model:          model,
		Prompt:         req.Prompt,
		N:              explicitN,
		AspectRatio:    aspectRatio,
		Resolution:     resolution,
		ReferenceIDs:   req.ReferenceIDs,
		RouteMode:      routeMode,
		AllowRelax:     req.AllowRelax,
		Extra:          extra,
	}

	waitCtx, cancel := context.WithTimeout(r.Context(), s.syncImageTimeout)
	defer cancel()

	submitted, err := s.jobs.SubmitJob(waitCtx, spec)
	if err != nil {
		writeOpenAIServiceError(w, err, "")
		return
	}
	if submitted == nil || strings.TrimSpace(submitted.JobID) == "" {
		writeOpenAIError(w, http.StatusInternalServerError, "server_error", "internal_error", "job service returned invalid record", "")
		return
	}

	finalRec, err := AwaitJob(waitCtx, s.jobs, submitted, nil)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			writeOpenAIError(
				w,
				http.StatusGatewayTimeout,
				"timeout_error",
				"gateway_timeout",
				fmt.Sprintf("image generation job %s exceeded synchronous timeout", submitted.JobID),
				submitted.JobID,
			)
			return
		}
		writeOpenAIServiceError(w, err, submitted.JobID)
		return
	}

	switch finalRec.Phase {
	case domain.PhaseSucceeded:
		urls := collectMediaURLs(finalRec)
		if len(urls) == 0 {
			writeOpenAIError(
				w,
				http.StatusBadGateway,
				"upstream_error",
				"empty_media_output",
				"image generation succeeded without media output URLs",
				finalRec.JobID,
			)
			return
		}
		revised := req.Prompt
		if msg := strings.TrimSpace(finalRec.Message); msg != "" && strings.HasPrefix(msg, "revised_prompt:") {
			revised = strings.TrimSpace(strings.TrimPrefix(msg, "revised_prompt:"))
		}
		items := make([]openAIImageData, 0, len(urls))
		for _, u := range urls {
			items = append(items, openAIImageData{
				URL:           u,
				RevisedPrompt: revised,
			})
		}
		created := finalRec.UpdatedAt
		if created.IsZero() {
			created = finalRec.CreatedAt
		}
		if created.IsZero() {
			created = time.Now().UTC()
		}
		writeJSON(w, http.StatusOK, openAIImageResponse{
			Created: created.Unix(),
			Data:    items,
		})

	case domain.PhaseCanceled:
		msg := "image generation job was canceled"
		code := "job_canceled"
		if finalRec.Error != nil {
			if finalRec.Error.Code != "" {
				code = finalRec.Error.Code
			}
			if finalRec.Error.Message != "" {
				msg = finalRec.Error.Message
			}
		} else if finalRec.Message != "" {
			msg = finalRec.Message
		}
		writeOpenAIError(w, http.StatusConflict, "invalid_request_error", code, msg, finalRec.JobID)

	default:
		msg := "image generation job failed"
		code := "job_failed"
		if finalRec.Error != nil {
			if finalRec.Error.Code != "" {
				code = finalRec.Error.Code
			}
			if finalRec.Error.Message != "" {
				msg = finalRec.Error.Message
			}
		} else if finalRec.Message != "" {
			msg = finalRec.Message
		}
		if code == "invalid_parameter" {
			writeOpenAIError(w, http.StatusBadRequest, "invalid_request_error", code, msg, finalRec.JobID)
			return
		}
		writeOpenAIError(w, http.StatusBadGateway, "upstream_error", code, msg, finalRec.JobID)
	}
}

func collectMediaURLs(rec *JobRecord) []string {
	if rec == nil {
		return nil
	}
	var out []string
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

var openAICanonicalAspectRatios = map[string]string{
	"1024x1024": "1:1",
	"512x512":   "1:1",
	"256x256":   "1:1",
	"1792x1024": "16:9",
	"1024x1792": "9:16",
	"1536x1024": "3:2",
	"1024x1536": "2:3",
}

func parseOpenAISize(size, explicitAspectRatio, explicitResolution string) (aspectRatio, resolution string, err error) {
	aspectRatio = strings.TrimSpace(explicitAspectRatio)
	resolution = strings.TrimSpace(explicitResolution)

	rawSize := strings.TrimSpace(size)
	if rawSize == "" || strings.EqualFold(rawSize, "auto") {
		return aspectRatio, resolution, nil
	}

	lower := strings.ToLower(rawSize)
	parts := strings.Split(lower, "x")
	if len(parts) != 2 {
		return "", "", fmt.Errorf("size must be 'auto' or 'WIDTHxHEIGHT' (got %q)", rawSize)
	}
	w, wErr := strconv.Atoi(parts[0])
	h, hErr := strconv.Atoi(parts[1])
	if wErr != nil || hErr != nil || w <= 0 || h <= 0 {
		return "", "", fmt.Errorf("size dimensions must be positive integers (got %q)", rawSize)
	}

	normalizedSize := fmt.Sprintf("%dx%d", w, h)
	if resolution == "" {
		resolution = normalizedSize
	}
	if aspectRatio == "" {
		if canonical, ok := openAICanonicalAspectRatios[normalizedSize]; ok {
			aspectRatio = canonical
		} else {
			g := gcd(w, h)
			aspectRatio = fmt.Sprintf("%d:%d", w/g, h/g)
		}
	}
	return aspectRatio, resolution, nil
}

func gcd(a, b int) int {
	for b != 0 {
		a, b = b, a%b
	}
	if a < 0 {
		return -a
	}
	return a
}

func writeOpenAIError(w http.ResponseWriter, status int, errType, code, message, jobID string) {
	writeJSON(w, status, openAIErrorResponse{
		Error: openAIErrorDetail{
			Message: SanitizeMessage(message),
			Type:    errType,
			Code:    code,
			JobID:   jobID,
		},
		JobID: jobID,
	})
}

func writeOpenAIServiceError(w http.ResponseWriter, err error, jobID string) {
	switch {
	case errors.Is(err, ErrInvalidRequest):
		writeOpenAIError(w, http.StatusBadRequest, "invalid_request_error", "invalid_request", err.Error(), jobID)
	case errors.Is(err, ErrJobNotFound):
		writeOpenAIError(w, http.StatusNotFound, "invalid_request_error", "job_not_found", err.Error(), jobID)
	case errors.Is(err, ErrServiceUnavailable):
		writeOpenAIError(w, http.StatusServiceUnavailable, "server_error", "service_unavailable", err.Error(), jobID)
	case errors.Is(err, context.DeadlineExceeded):
		writeOpenAIError(w, http.StatusGatewayTimeout, "timeout_error", "gateway_timeout", "image generation timed out", jobID)
	case errors.Is(err, context.Canceled):
		writeOpenAIError(w, http.StatusRequestTimeout, "timeout_error", "request_canceled", "request was canceled by caller", jobID)
	default:
		log.Printf("difflo openai handler internal service error: %s", SanitizeMessage(err.Error()))
		writeOpenAIError(w, http.StatusInternalServerError, "server_error", "internal_error", "internal server error", jobID)
	}
}
