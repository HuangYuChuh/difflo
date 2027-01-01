package flow

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

func TestResolveImageModel(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name          string
		spec          domain.JobSpec
		wantModel     string
		wantUpstream  string
		wantRatio     string
		wantRatioEnum int
		wantRes       string
		wantNativeRes int
	}{
		{
			name:          "default_1k_16_9",
			spec:          domain.JobSpec{Kind: domain.MediaImage, Model: "gemini-3.1-flash-image", Prompt: "a cat"},
			wantModel:     "gemini-3.1-flash-image",
			wantUpstream:  "BELUGA",
			wantRatio:     "16:9",
			wantRatioEnum: 3,
			wantRes:       "1k",
			wantNativeRes: 0,
		},
		{
			name:          "explicit_2k_uppercase_and_ratio",
			spec:          domain.JobSpec{Kind: domain.MediaImage, Model: "gemini-3.1-flash-image", Prompt: "a dog", Resolution: "2K", AspectRatio: "9:16"},
			wantModel:     "gemini-3.1-flash-image",
			wantUpstream:  "BELUGA",
			wantRatio:     "9:16",
			wantRatioEnum: 2,
			wantRes:       "2k",
			wantNativeRes: 2,
		},
		{
			name:          "model_2k_default",
			spec:          domain.JobSpec{Kind: domain.MediaImage, Model: "gemini-3.1-flash-image-2k", Prompt: "a tree", AspectRatio: "21:9"},
			wantModel:     "gemini-3.1-flash-image-2k",
			wantUpstream:  "BELUGA",
			wantRatio:     "21:9",
			wantRatioEnum: 10,
			wantRes:       "2k",
			wantNativeRes: 2,
		},
		{
			name:          "suffixed_portrait_1k",
			spec:          domain.JobSpec{Kind: domain.MediaImage, Model: "gemini-3.1-flash-image-portrait", Prompt: "portrait"},
			wantModel:     "gemini-3.1-flash-image-portrait",
			wantUpstream:  "BELUGA",
			wantRatio:     "9:16",
			wantRatioEnum: 2,
			wantRes:       "1k",
			wantNativeRes: 0,
		},
		{
			name:          "suffixed_square_2k",
			spec:          domain.JobSpec{Kind: domain.MediaImage, Model: "gemini-3.1-flash-image-square-2k", Prompt: "square"},
			wantModel:     "gemini-3.1-flash-image-square-2k",
			wantUpstream:  "BELUGA",
			wantRatio:     "1:1",
			wantRatioEnum: 1,
			wantRes:       "2k",
			wantNativeRes: 2,
		},
		{
			name:          "suffixed_four_three_2k",
			spec:          domain.JobSpec{Kind: domain.MediaImage, Model: "gemini-3.1-flash-image-four-three-2k", Prompt: "4:3"},
			wantModel:     "gemini-3.1-flash-image-four-three-2k",
			wantUpstream:  "BELUGA",
			wantRatio:     "4:3",
			wantRatioEnum: 5,
			wantRes:       "2k",
			wantNativeRes: 2,
		},
		{
			name:          "suffixed_three_four_1k",
			spec:          domain.JobSpec{Kind: domain.MediaImage, Model: "gemini-3.1-flash-image-three-four", Prompt: "3:4"},
			wantModel:     "gemini-3.1-flash-image-three-four",
			wantUpstream:  "BELUGA",
			wantRatio:     "3:4",
			wantRatioEnum: 4,
			wantRes:       "1k",
			wantNativeRes: 0,
		},
		{
			name:          "explicit_4k_resolution",
			spec:          domain.JobSpec{Kind: domain.MediaImage, Model: "gemini-3.1-flash-image", Prompt: "4k mountain", Resolution: "4K"},
			wantModel:     "gemini-3.1-flash-image",
			wantUpstream:  "BELUGA",
			wantRatio:     "16:9",
			wantRatioEnum: 3,
			wantRes:       "4k",
			wantNativeRes: 2,
		},
		{
			name:          "suffixed_8k_model",
			spec:          domain.JobSpec{Kind: domain.MediaImage, Model: "gemini-3.1-flash-image-landscape-8k", Prompt: "8k panorama"},
			wantModel:     "gemini-3.1-flash-image-landscape-8k",
			wantUpstream:  "BELUGA",
			wantRatio:     "16:9",
			wantRatioEnum: 3,
			wantRes:       "8k",
			wantNativeRes: 2,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ResolveImageModel(tc.spec)
			if err != nil {
				t.Fatalf("ResolveImageModel unexpected error: %v", err)
			}
			if got.Model != tc.wantModel || got.UpstreamModel != tc.wantUpstream ||
				got.AspectRatio != tc.wantRatio || got.AspectRatioEnum != tc.wantRatioEnum ||
				got.Resolution != tc.wantRes || got.NativeResolution != tc.wantNativeRes {
				t.Fatalf("unexpected resolved request: %+v", got)
			}
		})
	}

	invalidCases := []struct {
		name string
		spec domain.JobSpec
	}{
		{name: "video_kind", spec: domain.JobSpec{Kind: domain.MediaVideo, Model: "gemini-3.1-flash-image", Prompt: "p"}},
		{name: "empty_prompt", spec: domain.JobSpec{Kind: domain.MediaImage, Model: "gemini-3.1-flash-image", Prompt: "   "}},
		{name: "unsupported_model", spec: domain.JobSpec{Kind: domain.MediaImage, Model: "veo-3", Prompt: "p"}},
		{name: "unsupported_resolution_16k", spec: domain.JobSpec{Kind: domain.MediaImage, Model: "gemini-3.1-flash-image", Prompt: "p", Resolution: "16k"}},
		{name: "unsupported_aspect_ratio", spec: domain.JobSpec{Kind: domain.MediaImage, Model: "gemini-3.1-flash-image", Prompt: "p", AspectRatio: "7:5"}},
		{name: "removed_ratio_1_8_1k", spec: domain.JobSpec{Kind: domain.MediaImage, Model: "gemini-3.1-flash-image", Prompt: "p", Resolution: "1k", AspectRatio: "1:8"}},
		{name: "removed_ratio_1_8_2k", spec: domain.JobSpec{Kind: domain.MediaImage, Model: "gemini-3.1-flash-image", Prompt: "p", Resolution: "2k", AspectRatio: "1:8"}},
		{name: "removed_ratio_1_8_4k", spec: domain.JobSpec{Kind: domain.MediaImage, Model: "gemini-3.1-flash-image", Prompt: "p", Resolution: "4k", AspectRatio: "1:8"}},
		{name: "removed_ratio_1_8_8k", spec: domain.JobSpec{Kind: domain.MediaImage, Model: "gemini-3.1-flash-image", Prompt: "p", Resolution: "8k", AspectRatio: "1:8"}},
		{name: "removed_ratio_8_1_1k", spec: domain.JobSpec{Kind: domain.MediaImage, Model: "gemini-3.1-flash-image", Prompt: "p", Resolution: "1k", AspectRatio: "8:1"}},
		{name: "removed_ratio_8_1_2k", spec: domain.JobSpec{Kind: domain.MediaImage, Model: "gemini-3.1-flash-image", Prompt: "p", Resolution: "2k", AspectRatio: "8:1"}},
		{name: "removed_ratio_8_1_4k", spec: domain.JobSpec{Kind: domain.MediaImage, Model: "gemini-3.1-flash-image", Prompt: "p", Resolution: "4k", AspectRatio: "8:1"}},
		{name: "removed_ratio_8_1_8k", spec: domain.JobSpec{Kind: domain.MediaImage, Model: "gemini-3.1-flash-image", Prompt: "p", Resolution: "8k", AspectRatio: "8:1"}},
		{name: "references_rejected_in_issue22", spec: domain.JobSpec{Kind: domain.MediaImage, Model: "gemini-3.1-flash-image", Prompt: "p", ReferenceIDs: []string{"ast_123"}}},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ResolveImageModel(tc.spec); !errors.Is(err, ErrInvalidParameter) {
				t.Fatalf("expected ErrInvalidParameter, got %v", err)
			}
		})
	}

	if len(SupportedImageModels()) != 24 {
		t.Fatalf("expected 24 supported image models, got %d", len(SupportedImageModels()))
	}
	if len(SupportedResolutions()) != 4 {
		t.Fatalf("expected 4 supported resolutions (1k, 2k, 4k, 8k), got %v", SupportedResolutions())
	}
	ratios := SupportedAspectRatios()
	if len(ratios) != 12 {
		t.Fatalf("expected 12 supported aspect ratios, got %d: %v", len(ratios), ratios)
	}
	for _, r := range ratios {
		if r == "1:8" || r == "8:1" {
			t.Fatalf("unsupported extreme ratio %q must not be present in SupportedAspectRatios()", r)
		}
	}
	wantRatios := []string{"1:1", "3:4", "4:3", "9:16", "16:9", "2:3", "3:2", "4:5", "5:4", "21:9", "1:4", "4:1"}
	for _, want := range wantRatios {
		if _, err := ResolveImageModel(domain.JobSpec{Kind: domain.MediaImage, Model: "gemini-3.1-flash-image", Prompt: "ok", AspectRatio: want}); err != nil {
			t.Fatalf("expected supported ratio %q to resolve, got %v", want, err)
		}
	}
}

func TestYesCaptchaSolver(t *testing.T) {
	t.Parallel()

	t.Run("success_after_slot_retry_and_polling", func(t *testing.T) {
		var createCalls atomic.Int32
		var pollCalls atomic.Int32
		var capturedSoftID string
		var capturedMinScore float64

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch r.URL.Path {
			case "/createTask":
				var body map[string]any
				_ = json.NewDecoder(r.Body).Decode(&body)
				capturedSoftID, _ = body["softID"].(string)
				if task, ok := body["task"].(map[string]any); ok {
					capturedMinScore, _ = task["minScore"].(float64)
				}
				if createCalls.Add(1) == 1 {
					_, _ = w.Write([]byte(`{"errorId":1,"errorCode":"ERROR_NO_SLOT_AVAILABLE","errorDescription":"busy"}`))
					return
				}
				_, _ = w.Write([]byte(`{"errorId":0,"taskId":"task-yc-101"}`))
			case "/getTaskResult":
				if pollCalls.Add(1) == 1 {
					_, _ = w.Write([]byte(`{"errorId":0,"status":"processing"}`))
					return
				}
				_, _ = w.Write([]byte(`{"errorId":0,"status":"ready","solution":{"gRecaptchaResponse":"tok-solved-999","userAgent":"CustomUA/2.0"}}`))
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()

		v := newTestVault(t)
		if err := v.Set("flow/captcha/key", vault.NewSecretString("yc-secret-key-abc")); err != nil {
			t.Fatal(err)
		}
		solver, err := NewYesCaptchaSolver(YesCaptchaConfig{
			BaseURL:         srv.URL,
			VaultKey:        "flow/captcha/key",
			Vault:           v,
			PollInterval:    2 * time.Millisecond,
			MaxPollAttempts: 5,
			SlotBackoff:     []time.Duration{2 * time.Millisecond},
		})
		if err != nil {
			t.Fatalf("NewYesCaptchaSolver: %v", err)
		}

		sol, err := solver.Solve(t.Context(), CaptchaRequest{
			WebsiteURL: "https://flow.google.com/project/p1",
			WebsiteKey: DefaultRecaptchaSiteKey,
			PageAction: ImageGenerationAction,
		})
		if err != nil {
			t.Fatalf("Solve failed: %v", err)
		}
		if sol.Token != "tok-solved-999" || sol.UserAgent != "CustomUA/2.0" {
			t.Fatalf("unexpected solution: %+v", sol)
		}
		if createCalls.Load() != 2 || pollCalls.Load() != 2 {
			t.Fatalf("unexpected call counts create=%d poll=%d", createCalls.Load(), pollCalls.Load())
		}
		if capturedSoftID != "33424" || capturedMinScore != 0.9 {
			t.Fatalf("unexpected createTask params softID=%q minScore=%v", capturedSoftID, capturedMinScore)
		}
	})

	t.Run("error_failure_and_secret_redaction", func(t *testing.T) {
		secretKey := "yc-super-secret-client-key-778899"
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"errorId":12,"errorCode":"ERROR_ZERO_BALANCE","errorDescription":"zero balance for ` + secretKey + `"}`))
		}))
		defer srv.Close()

		solver, err := NewYesCaptchaSolver(YesCaptchaConfig{
			BaseURL:      srv.URL,
			APIKey:       secretKey,
			PollInterval: time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewYesCaptchaSolver: %v", err)
		}

		_, err = solver.Solve(t.Context(), CaptchaRequest{})
		if !errors.Is(err, ErrCaptchaFailed) {
			t.Fatalf("expected ErrCaptchaFailed, got %v", err)
		}
		if strings.Contains(err.Error(), secretKey) {
			t.Fatalf("error leaked YesCaptcha clientKey: %v", err)
		}
	})

	t.Run("missing_key_fails_loudly", func(t *testing.T) {
		solver, err := NewYesCaptchaSolver(YesCaptchaConfig{
			BaseURL: "https://api.yescaptcha.com",
		})
		if err != nil {
			t.Fatalf("NewYesCaptchaSolver: %v", err)
		}
		if err := solver.ValidateConfigured(); !errors.Is(err, ErrCaptchaFailed) {
			t.Fatalf("expected ErrCaptchaFailed from ValidateConfigured, got %v", err)
		}
		if _, err := solver.Solve(t.Context(), CaptchaRequest{}); !errors.Is(err, ErrCaptchaFailed) {
			t.Fatalf("expected ErrCaptchaFailed from Solve, got %v", err)
		}
	})
}
