package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

func TestFlowZeroCreditQuoteConsistency(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name       string
		tier       domain.FlowTier
		kind       domain.MediaKind
		model      string
		wantStatus int
		wantReason string
	}{
		{"unknown image rejected", domain.FlowTierUnknown, domain.MediaImage, "gemini-3.1-flash-image", http.StatusUnprocessableEntity, "insufficient_quota"},
		{"free image rejected", domain.FlowTierFree, domain.MediaImage, "gemini-3.1-flash-image", http.StatusUnprocessableEntity, "insufficient_quota"},
		{"plus image rejected", domain.FlowTierPlus, domain.MediaImage, "gemini-3.1-flash-image", http.StatusUnprocessableEntity, "insufficient_quota"},
		{"ult image allowed", domain.FlowTierUlt, domain.MediaImage, "gemini-3.1-flash-image", http.StatusOK, ""},
		{"ultra image allowed", domain.FlowTierUltra, domain.MediaImage, "gemini-3.1-flash-image", http.StatusOK, ""},
		{"ult video rejected", domain.FlowTierUlt, domain.MediaVideo, "veo-3.1-lite", http.StatusUnprocessableEntity, "insufficient_quota"},
		{"ultra video rejected", domain.FlowTierUltra, domain.MediaVideo, "veo-3.1-lite", http.StatusUnprocessableEntity, "insufficient_quota"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			acc := domain.AccountState{
				ID:       "flow-1",
				Provider: "flow",
				Tier:     tc.tier,
				Enabled:  true,
				Buckets: []domain.CreditBucket{
					{Kind: domain.BucketMonthlySub, Remaining: 0, KnownExact: true},
				},
				Capabilities: domain.CapabilitySet{
					MediaKinds: []domain.MediaKind{domain.MediaImage, domain.MediaVideo},
				},
			}
			srv := NewServer("127.0.0.1:0", "test",
				WithClock(func() time.Time { return now }),
				WithQuoteService(QuoteServiceFunc(func(context.Context) ([]domain.AccountState, error) {
					return []domain.AccountState{acc}, nil
				})),
			)
			body, _ := json.Marshal(map[string]any{
				"kind":   tc.kind,
				"model":  tc.model,
				"prompt": "test prompt",
			})
			req := httptest.NewRequest(http.MethodPost, "/v1/media/quote", bytes.NewReader(body))
			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, req)

			if rec.Code != tc.wantStatus {
				t.Fatalf("status=%d, want %d; body=%s", rec.Code, tc.wantStatus, rec.Body.String())
			}
			if tc.wantStatus == http.StatusOK {
				var okResp QuoteResponse
				if err := json.Unmarshal(rec.Body.Bytes(), &okResp); err != nil {
					t.Fatalf("decode quote ok: %v", err)
				}
				if len(okResp.Candidates) != 1 || okResp.Candidates[0].AccountID != "flow-1" {
					t.Fatalf("unexpected candidates: %+v", okResp.Candidates)
				}
			} else {
				var errResp QuoteUnprocessableResponse
				if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil {
					t.Fatalf("decode quote 422: %v", err)
				}
				if len(errResp.Rejections) != 1 || errResp.Rejections[0].Reason != tc.wantReason {
					t.Fatalf("rejections=%+v, want reason %q", errResp.Rejections, tc.wantReason)
				}
			}
		})
	}
}

func TestFlowRequestLogsJSONAlwaysIncludesCaptchaRetries(t *testing.T) {
	t.Parallel()

	svc := &fakeRequestLogSvc{
		logs: []FlowRequestLogView{
			{
				ID:             1,
				Model:          "gemini-3.1-flash-image",
				Account:        "alice@example.com",
				Status:         "succeeded",
				DurationMS:     120,
				CaptchaRetries: 0,
				CreatedAt:      time.Now().UTC(),
			},
			{
				ID:             2,
				Model:          "gemini-3.1-flash-image",
				Account:        "alice@example.com",
				Status:         "succeeded",
				DurationMS:     240,
				CaptchaRetries: -5,
				CreatedAt:      time.Now().UTC(),
			},
		},
		total: 2,
	}
	srv := NewServer("127.0.0.1:0", "test", WithFlowRequestLogService(svc))
	req := httptest.NewRequest(http.MethodGet, "/console/api/flow/request-logs", nil)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /console/api/flow/request-logs = %d: %s", rec.Code, rec.Body.String())
	}

	var raw struct {
		Logs []map[string]any `json:"logs"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &raw); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if len(raw.Logs) != 2 {
		t.Fatalf("expected 2 logs, got %d", len(raw.Logs))
	}
	for i, row := range raw.Logs {
		v, present := row["captcha_retries"]
		if !present {
			t.Fatalf("log[%d] missing captcha_retries field: %+v", i, row)
		}
		if num, ok := v.(float64); !ok || num != 0 {
			t.Fatalf("log[%d] captcha_retries=%v, want 0", i, v)
		}
	}
}
