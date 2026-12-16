package libtv

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/engine"
	"github.com/HuangYuChuh/difflo/internal/ledger"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

func TestErrorClassificationAndSecretRedaction(t *testing.T) {
	cases := []struct {
		name     string
		errText  string
		wantCode string
		wantCat  ErrorCategory
	}{
		{"quota_zh", "当前账号积分不足，请充值", ErrCodeQuotaExhausted, CategoryAccountQuota},
		{"quota_en", "insufficient credit for this operation", ErrCodeQuotaExhausted, CategoryAccountQuota},
		{"downstream_resource_exhausted", "downstream resource_exhausted: insufficient credit on upstream pool", ErrCodeDownstreamCapacity, CategoryDownstreamCapacity},
		{"downstream_api_call_error", "api_call_error: 渠道请求失败", ErrCodeDownstreamCapacity, CategoryDownstreamCapacity},
		{"moderation", "rejected by content_policy (nsfw)", ErrCodeModerationRejected, CategoryHardModeration},
		{"transient", "connection reset by peer", ErrCodeTransient, CategoryTransient},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			code, cat := ClassifyError(tc.errText)
			if code != tc.wantCode || cat != tc.wantCat {
				t.Fatalf("ClassifyError(%q) = (%s, %s), want (%s, %s)", tc.errText, code, cat, tc.wantCode, tc.wantCat)
			}
		})
	}

	rawBearer := "Bearer tok_bearer_secret_987654"
	mux := http.NewServeMux()
	mux.HandleFunc("/mcp", func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "upstream failure with "+rawBearer, http.StatusUnauthorized)
	})
	srv, httpClient := newTestHTTPServer(t, mux)
	v := newTestVault(t)
	adp := New(Config{
		MCPEndpoint: srv.URL + "/mcp",
		Vault:       v,
		HTTPClient:  httpClient,
		Accounts:    map[string]AccountConfig{"acc-1": {}},
	})
	_ = adp.OAuth().SaveTokenBundle("acc-1", TokenBundle{
		AccessToken: vault.NewSecretString("tok_secret_should_not_leak"),
		ExpiresAt:   time.Now().Add(time.Hour),
	})
	_, err := adp.Poll(context.Background(), adapter.UpstreamReceipt{
		Provider:      ProviderName,
		AccountID:     "acc-1",
		UpstreamJobID: "proj-1:task-1",
	})
	if err == nil || strings.Contains(err.Error(), "tok_bearer_secret_987654") || strings.Contains(err.Error(), "tok_secret_should_not_leak") {
		t.Fatalf("expected redacted error, got %v", err)
	}
}

func TestEndToEndPrepareUploadSubmitPollReconcileAndSecurity(t *testing.T) {
	var ossUploadHit atomic.Int32
	var createNodeCalls atomic.Int32
	var pollStep atomic.Int32
	var lastCreatedPrompt string
	var resultHostOverride atomic.Value
	trustedURL := testURL("https", DefaultAllowedResultHost, "/output/img1.png")
	resultHostOverride.Store(trustedURL)

	var srvURL string
	mux := http.NewServeMux()
	mux.HandleFunc("/oss-upload", func(w http.ResponseWriter, r *http.Request) {
		ossUploadHit.Add(1)
		if r.Header.Get("Authorization") != "" {
			http.Error(w, "oss upload must not send Authorization header", http.StatusBadRequest)
			return
		}
		if err := r.ParseMultipartForm(1 << 20); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if r.FormValue("policy") != "oss-policy-1" {
			http.Error(w, "missing policy field", http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("/mcp", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID     int64 `json:"id"`
			Params struct {
				Name      string         `json:"name"`
				Arguments map[string]any `json:"arguments"`
			} `json:"params"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)

		writeMCP := func(payload any) {
			w.Header().Set("Content-Type", "application/json")
			raw, _ := json.Marshal(payload)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result": map[string]any{
					"content": []map[string]any{
						{"type": "text", "text": string(raw)},
					},
				},
			})
		}

		switch req.Params.Name {
		case "doctor":
			writeMCP(map[string]any{
				"status":             "ready",
				"executionAdmission": map[string]any{"canvasRun": true},
				"membership":         map[string]any{"active": true},
			})
		case "list_projects":
			writeMCP(map[string]any{"projects": []any{}})
		case "create_project":
			writeMCP(map[string]any{"uuid": "proj-uuid-2026-w51"})
		case "upload_ticket":
			writeMCP(map[string]any{
				"uploadUrl": srvURL + "/oss-upload",
				"ticketId":  "ticket-1",
				"objectKey": "uploads/ref.png",
				"fields":    map[string]string{"policy": "oss-policy-1"},
			})
		case "upload_complete":
			writeMCP(map[string]any{"nodeId": "node-ref-99"})
		case "create_node":
			createNodeCalls.Add(1)
			lastCreatedPrompt, _ = req.Params.Arguments["prompt"].(string)
			idem, _ := req.Params.Arguments["idempotencyKey"].(string)
			if !IdempotencyKeyRegex.MatchString(idem) {
				http.Error(w, "invalid idempotency key", http.StatusBadRequest)
				return
			}
			writeMCP(map[string]any{
				"taskId":      "task-abc-123",
				"nodeId":      "node-out-456",
				"projectUuid": "proj-uuid-2026-w51",
			})
		case "task_status":
			step := pollStep.Add(1)
			if step == 1 {
				writeMCP(map[string]any{"status": "RUNNING", "progress": 45})
				return
			}
			writeMCP(map[string]any{"status": "SUCCEEDED", "progress": 100, "nodeId": "node-out-456"})
		case "read_node":
			writeMCP(map[string]any{
				"mediaUrls": []string{resultHostOverride.Load().(string)},
			})
		default:
			http.Error(w, "unexpected tool "+req.Params.Name, http.StatusBadRequest)
		}
	})

	srv, httpClient := newTestHTTPServer(t, mux)
	srvURL = srv.URL

	v := newTestVault(t)
	adp := New(Config{
		MCPEndpoint: srv.URL + "/mcp",
		Vault:       v,
		HTTPClient:  httpClient,
		Accounts: map[string]AccountConfig{
			"libtv-acc-1": {ExpectedMember: true},
		},
		ReferenceLoader: func(_ context.Context, refID string) (ReferenceAsset, error) {
			return ReferenceAsset{
				Filename:    refID + ".png",
				ContentType: "image/png",
				Data:        []byte("fake-png-bytes"),
			}, nil
		},
		Clock: func() time.Time {
			return time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
		},
	})

	if adp.Name() != "libtv" || adp.Channel() != domain.ChannelOfficialMCP {
		t.Fatalf("unexpected adapter metadata: name=%s channel=%s", adp.Name(), adp.Channel())
	}
	caps := adp.Capabilities()
	if len(caps.Models) != 5 || caps.MaxReferences != 4 {
		t.Fatalf("unexpected capabilities: %+v", caps)
	}
	if _, err := adp.Quota(context.Background(), "libtv-acc-1"); !errors.Is(err, adapter.ErrQuotaUnsupported) {
		t.Fatalf("expected ErrQuotaUnsupported, got %v", err)
	}

	if err := adp.OAuth().SaveTokenBundle("libtv-acc-1", TokenBundle{
		AccessToken: vault.NewSecretString("tok_live_secret_001"),
		ExpiresAt:   time.Date(2026, 12, 16, 14, 0, 0, 0, time.UTC),
	}); err != nil {
		t.Fatalf("SaveTokenBundle: %v", err)
	}

	spec := domain.JobSpec{
		IdempotencyKey: "job-idem-20261216-01",
		Kind:           domain.MediaImage,
		Model:          "gemini-3-pro-image-preview",
		Prompt:         "cyberpunk skyline at dusk",
		AspectRatio:    "16:9",
		Resolution:     "2K",
		ReferenceIDs:   []string{"ref-img-1"},
	}

	prepared, err := adp.Prepare(context.Background(), "libtv-acc-1", spec)
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	if ossUploadHit.Load() != 1 || prepared.UploadedAssets["ref-img-1"] != "node-ref-99" {
		t.Fatalf("expected reference upload to node-ref-99, got %+v (hits=%d)", prepared.UploadedAssets, ossUploadHit.Load())
	}

	receipt, err := adp.Submit(context.Background(), prepared)
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	if receipt.UpstreamJobID != "proj-uuid-2026-w51:task-abc-123" {
		t.Fatalf("unexpected receipt UpstreamJobID: %q", receipt.UpstreamJobID)
	}
	if !strings.Contains(lastCreatedPrompt, "{{Node node-ref-99}}") {
		t.Fatalf("expected {{Node node-ref-99}} in prompt, got %q", lastCreatedPrompt)
	}

	st1, err := adp.Poll(context.Background(), receipt)
	if err != nil || st1.Phase != domain.PhaseRunning {
		t.Fatalf("expected RUNNING on 1st poll, got %+v err=%v", st1, err)
	}

	st2, err := adp.Poll(context.Background(), receipt)
	if err != nil || st2.Phase != domain.PhaseSucceeded {
		t.Fatalf("expected SUCCEEDED on 2nd poll, got %+v err=%v", st2, err)
	}
	if len(st2.MediaURLs) != 1 || st2.MediaURLs[0] != trustedURL {
		t.Fatalf("unexpected media urls: %v", st2.MediaURLs)
	}

	recStatus, err := adp.Reconcile(context.Background(), "libtv-acc-1", spec.IdempotencyKey)
	if err != nil || recStatus.Phase != domain.PhaseSucceeded {
		t.Fatalf("Reconcile failed: %+v err=%v", recStatus, err)
	}
	if createNodeCalls.Load() != 1 {
		t.Fatalf("create_node must be called exactly once, got %d", createNodeCalls.Load())
	}

	resultHostOverride.Store(testURL("https", "other-host", "/payload.png"))
	if _, err := adp.Poll(context.Background(), receipt); !errors.Is(err, ErrUntrustedResultHost) {
		t.Fatalf("expected ErrUntrustedResultHost for untrusted host, got %v", err)
	}
	resultHostOverride.Store(testURL("http", DefaultAllowedResultHost, "/output/img1.png"))
	if _, err := adp.Poll(context.Background(), receipt); !errors.Is(err, ErrUntrustedResultHost) {
		t.Fatalf("expected ErrUntrustedResultHost for non-https, got %v", err)
	}
}

func TestLibTVAdapterIntegratedWithEngineAndLedger(t *testing.T) {
	trustedURL := testURL("https", DefaultAllowedResultHost, "/output/engine-img.png")
	var createNodeCalls atomic.Int32

	mux := http.NewServeMux()
	mux.HandleFunc("/mcp", func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		var req struct {
			ID     int64 `json:"id"`
			Params struct {
				Name string `json:"name"`
			} `json:"params"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)

		writeMCP := func(payload any) {
			w.Header().Set("Content-Type", "application/json")
			raw, _ := json.Marshal(payload)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result": map[string]any{
					"content": []map[string]any{{"type": "text", "text": string(raw)}},
				},
			})
		}

		switch req.Params.Name {
		case "doctor":
			if strings.Contains(auth, "tok_bad_account") {
				writeMCP(map[string]any{
					"status":             "blocked",
					"executionAdmission": map[string]any{"canvasRun": false},
				})
				return
			}
			writeMCP(map[string]any{
				"status":             "ready",
				"executionAdmission": map[string]any{"canvasRun": true},
				"membership":         map[string]any{"active": true},
			})
		case "list_projects":
			writeMCP(map[string]any{
				"projects": []map[string]any{{"uuid": "proj-engine-w51", "name": "difflo-2026-W51"}},
			})
		case "create_node":
			createNodeCalls.Add(1)
			writeMCP(map[string]any{
				"taskId":      "task-eng-1",
				"nodeId":      "node-eng-1",
				"projectUuid": "proj-engine-w51",
			})
		case "task_status":
			writeMCP(map[string]any{"status": "SUCCEEDED", "progress": 100, "nodeId": "node-eng-1"})
		case "read_node":
			writeMCP(map[string]any{"mediaUrls": []string{trustedURL}})
		default:
			http.Error(w, "unexpected tool "+req.Params.Name, http.StatusBadRequest)
		}
	})

	srv, httpClient := newTestHTTPServer(t, mux)
	v := newTestVault(t)
	adp := New(Config{
		MCPEndpoint: srv.URL + "/mcp",
		Vault:       v,
		HTTPClient:  httpClient,
		Accounts: map[string]AccountConfig{
			"libtv-bad":  {ExpectedMember: true},
			"libtv-good": {ExpectedMember: true},
		},
		Clock: func() time.Time {
			return time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
		},
	})

	exp := time.Date(2026, 12, 16, 14, 0, 0, 0, time.UTC)
	_ = adp.OAuth().SaveTokenBundle("libtv-bad", TokenBundle{AccessToken: vault.NewSecretString("tok_bad_account"), ExpiresAt: exp})
	_ = adp.OAuth().SaveTokenBundle("libtv-good", TokenBundle{AccessToken: vault.NewSecretString("tok_good_account"), ExpiresAt: exp})

	ctx := context.Background()
	memLedger := ledger.NewMemoryLedger()
	for idx, id := range []string{"libtv-bad", "libtv-good"} {
		if err := memLedger.UpsertAccount(ctx, domain.AccountState{
			ID:             id,
			Provider:       adp.Name(),
			Alias:          id,
			Channel:        adp.Channel(),
			Enabled:        true,
			Priority:       idx + 1,
			MaxConcurrency: 2,
			Capabilities:   adp.Capabilities(),
			Buckets: []domain.CreditBucket{{
				Kind:       domain.BucketMonthlySub,
				Remaining:  100,
				KnownExact: false,
			}},
			Health: domain.HealthSnapshot{SuccessRate: 1.0, EWMALatency: 2 * time.Second},
		}); err != nil {
			t.Fatalf("UpsertAccount(%s): %v", id, err)
		}
	}

	eng := engine.New(memLedger, map[string]adapter.ProviderAdapter{adp.Name(): adp}, engine.Config{
		PollInterval:         5 * time.Millisecond,
		DefaultEstimatedCost: 1.0,
	})
	defer func() { _ = eng.Close(context.Background()) }()

	job, err := eng.Submit(ctx, domain.JobSpec{
		IdempotencyKey: "libtv-engine-e2e-01",
		Kind:           domain.MediaImage,
		Model:          "gpt-image-2",
		Prompt:         "studio portrait lighting",
		AspectRatio:    "1:1",
		Resolution:     "1K",
	})
	if err != nil {
		t.Fatalf("engine.Submit: %v", err)
	}

	events, unsub, err := eng.Subscribe(job.ID)
	if err != nil {
		t.Fatalf("engine.Subscribe: %v", err)
	}
	defer unsub()
	for range events {
	}

	finalJob, err := eng.Get(job.ID)
	if err != nil {
		t.Fatalf("engine.Get: %v", err)
	}
	if finalJob.Phase != domain.PhaseSucceeded || finalJob.AccountID != "libtv-good" {
		t.Fatalf("expected failover to libtv-good and SUCCEEDED, got %+v", finalJob)
	}
	if len(finalJob.MediaURLs) != 1 || finalJob.MediaURLs[0] != trustedURL {
		t.Fatalf("unexpected MediaURLs: %v", finalJob.MediaURLs)
	}
	if createNodeCalls.Load() != 1 {
		t.Fatalf("expected 1 create_node call, got %d", createNodeCalls.Load())
	}
}
