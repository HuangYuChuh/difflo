package engine_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/adapter/kling"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/engine"
	"github.com/HuangYuChuh/difflo/internal/ledger"
	"github.com/HuangYuChuh/difflo/internal/mcpclient"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func klingTestURL(scheme, host, rawPath string) string {
	return scheme + ":" + "//" + host + rawPath
}

type klingSubmitBehavior struct {
	httpStatus int
	httpBody   string
	rpcCode    int
	rpcMsg     string
	isToolErr  bool
	toolText   string
	structured map[string]any
	resultJSON map[string]any
	rawErr     error
}

type realKlingHarness struct {
	provider   *kling.Provider
	ledger     *ledger.SQLiteLedger
	engine     *engine.Engine
	clock      *manualClock
	whoAmIHits map[string]*atomic.Int32
	submitHits map[string]*atomic.Int32
	queryHits  map[string]*atomic.Int32
	resultURL  string
}

func newRealKlingTwoAccountHarness(
	t *testing.T,
	region kling.Region,
	firstSubmit klingSubmitBehavior,
	secondSubmit *klingSubmitBehavior,
) *realKlingHarness {
	t.Helper()

	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "difflo.db")

	t0 := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	clock := newManualClock(t0)

	sqll, err := ledger.NewSQLiteLedger(dbPath, ledger.WithClock(clock.Now), ledger.WithPendingChargeReview(kling.ProviderName))
	if err != nil {
		t.Fatalf("NewSQLiteLedger: %v", err)
	}
	t.Cleanup(func() { _ = sqll.Close() })

	v, err := vault.NewMemoryVault(bytes.Repeat([]byte{0x42}, vault.AES256KeySize))
	if err != nil {
		t.Fatalf("NewMemoryVault: %v", err)
	}

	pinnedHost := strings.Join([]string{"klingai", "com"}, ".")
	resultHost := strings.Join([]string{"v9-cdn", "kwai-pro", "com"}, ".")
	if region == kling.RegionGlobal {
		pinnedHost = strings.Join([]string{"kling", "ai"}, ".")
		resultHost = strings.Join([]string{"cdn-global", "example-cdn", "net"}, ".")
	}
	origin := klingTestURL("https", pinnedHost, "")
	resultURL := klingTestURL("https", resultHost, "/kling/out.png")

	tokAcc1 := "tok_kling_acc1_secret"
	tokAcc2 := "tok_kling_acc2_secret"
	users := map[string]struct {
		account string
		userID  int64
	}{
		"Bearer " + tokAcc1: {account: "kling-1", userID: 71001},
		"Bearer " + tokAcc2: {account: "kling-2", userID: 71002},
	}

	prefix := kling.TokenPrefix + string(region) + "/"
	oauth := mcpclient.NewOAuthClient(mcpclient.OAuthConfig{
		Vault:     v,
		KeyLayout: mcpclient.PrefixKeyLayout(prefix, kling.PendingPrefix+string(region)+"/"),
	})
	for accID, info := range map[string]struct {
		tok     string
		subject string
	}{
		"kling-1": {tok: tokAcc1, subject: "71001"},
		"kling-2": {tok: tokAcc2, subject: "71002"},
	} {
		if sErr := oauth.SaveTokenBundle(accID, mcpclient.TokenBundle{
			AccessToken:    vault.NewSecretString(info.tok),
			Subject:        vault.NewSecretString(info.subject),
			Resource:       origin + "/mcp/plugin",
			TokenEndpoint:  origin + "/auth/token",
			RequestedScope: kling.GenerationScopes,
			Scope:          kling.GenerationScopes,
			ExpiresAt:      time.Now().Add(2 * time.Hour),
		}); sErr != nil {
			t.Fatalf("SaveTokenBundle(%s): %v", accID, sErr)
		}
		if uErr := sqll.UpsertAccount(ctx, domain.AccountState{
			ID:             accID,
			Provider:       kling.ProviderName,
			Channel:        domain.ChannelOfficialMCP,
			Enabled:        true,
			Priority:       map[string]int{"kling-1": 1, "kling-2": 2}[accID],
			MaxConcurrency: 2,
			Capabilities:   domain.CapabilitySet{MediaKinds: []domain.MediaKind{domain.MediaImage}},
			Buckets:        []domain.CreditBucket{{Kind: domain.BucketMonthlySub, Remaining: 100, KnownExact: true}},
			Health:         domain.HealthSnapshot{SuccessRate: 1.0, EWMALatency: 100 * time.Millisecond},
		}); uErr != nil {
			t.Fatalf("UpsertAccount(%s): %v", accID, uErr)
		}
	}

	whoHits := map[string]*atomic.Int32{"kling-1": {}, "kling-2": {}}
	subHits := map[string]*atomic.Int32{"kling-1": {}, "kling-2": {}}
	qryHits := map[string]*atomic.Int32{"kling-1": {}, "kling-2": {}}
	var mu sync.Mutex
	taskGenByAcc := make(map[string]string)

	jsonResp := func(status int, payload any) *http.Response {
		b, _ := json.Marshal(payload)
		hdr := make(http.Header)
		hdr.Set("Content-Type", "application/json")
		return &http.Response{
			StatusCode: status,
			Header:     hdr,
			Body:       io.NopCloser(bytes.NewReader(b)),
		}
	}

	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		uInfo, ok := users[req.Header.Get("Authorization")]
		if !ok {
			return jsonResp(http.StatusUnauthorized, map[string]any{"error": "missing bearer"}), nil
		}
		bodyBytes, _ := io.ReadAll(req.Body)
		var rpcReq struct {
			ID     any            `json:"id"`
			Method string         `json:"method"`
			Params map[string]any `json:"params"`
		}
		_ = json.Unmarshal(bodyBytes, &rpcReq)

		switch rpcReq.Method {
		case "initialize":
			return jsonResp(http.StatusOK, map[string]any{
				"jsonrpc": "2.0",
				"id":      rpcReq.ID,
				"result":  map[string]any{"protocolVersion": "2025-03-26", "capabilities": map[string]any{}},
			}), nil
		case "notifications/initialized":
			return &http.Response{
				StatusCode: http.StatusAccepted,
				Header:     make(http.Header),
				Body:       io.NopCloser(strings.NewReader("")),
			}, nil
		case "tools/list":
			return jsonResp(http.StatusOK, map[string]any{
				"jsonrpc": "2.0",
				"id":      rpcReq.ID,
				"result": map[string]any{
					"tools": []map[string]any{
						{"name": "who_am_i"},
						{"name": "query_membership_and_credits"},
						{"name": "text_to_image"},
						{"name": "query_tasks"},
					},
				},
			}), nil
		case "tools/call":
			toolName, _ := rpcReq.Params["name"].(string)
			switch toolName {
			case "who_am_i":
				whoHits[uInfo.account].Add(1)
				payload, _ := json.Marshal(map[string]any{
					"user": map[string]any{"userId": uInfo.userID},
					"availableModels": map[string]any{
						"text_to_image": map[string]any{
							"defaultModel": "kling-image-v2",
							"models": []map[string]any{
								{
									"model": "kling-image-v2",
									"arguments": []map[string]any{
										{"name": "prompt", "required": true},
									},
								},
							},
						},
					},
				})
				return jsonResp(http.StatusOK, map[string]any{
					"jsonrpc": "2.0",
					"id":      rpcReq.ID,
					"result":  map[string]any{"content": []map[string]any{{"type": "text", "text": string(payload)}}},
				}), nil

			case "query_membership_and_credits":
				payload, _ := json.Marshal(map[string]any{
					"userId":                 uInfo.userID,
					"membershipType":         "PRO",
					"availableRemainCredits": 100.0,
				})
				return jsonResp(http.StatusOK, map[string]any{
					"jsonrpc": "2.0",
					"id":      rpcReq.ID,
					"result":  map[string]any{"content": []map[string]any{{"type": "text", "text": string(payload)}}},
				}), nil

			case "text_to_image":
				subHits[uInfo.account].Add(1)
				var beh *klingSubmitBehavior
				if uInfo.account == "kling-1" {
					beh = &firstSubmit
				} else if secondSubmit != nil {
					beh = secondSubmit
				}
				if beh != nil {
					if beh.rawErr != nil {
						return nil, beh.rawErr
					}
					if beh.httpStatus != 0 {
						hdr := make(http.Header)
						hdr.Set("Content-Type", "application/json")
						return &http.Response{
							StatusCode: beh.httpStatus,
							Header:     hdr,
							Body:       io.NopCloser(strings.NewReader(beh.httpBody)),
						}, nil
					}
					if beh.rpcCode != 0 {
						return jsonResp(http.StatusOK, map[string]any{
							"jsonrpc": "2.0",
							"id":      rpcReq.ID,
							"error":   map[string]any{"code": beh.rpcCode, "message": beh.rpcMsg},
						}), nil
					}
					if beh.isToolErr {
						res := map[string]any{"isError": true}
						if beh.toolText != "" {
							res["content"] = []map[string]any{{"type": "text", "text": beh.toolText}}
						}
						if beh.structured != nil {
							res["structuredContent"] = beh.structured
							if id, ok := beh.structured["taskId"].(string); ok && id != "" {
								mu.Lock()
								taskGenByAcc[uInfo.account] = id
								mu.Unlock()
							}
							if id, ok := beh.structured["generationId"].(string); ok && id != "" {
								mu.Lock()
								taskGenByAcc[uInfo.account] = id
								mu.Unlock()
							}
						}
						return jsonResp(http.StatusOK, map[string]any{
							"jsonrpc": "2.0",
							"id":      rpcReq.ID,
							"result":  res,
						}), nil
					}
					if beh.resultJSON != nil {
						b, _ := json.Marshal(beh.resultJSON)
						return jsonResp(http.StatusOK, map[string]any{
							"jsonrpc": "2.0",
							"id":      rpcReq.ID,
							"result":  map[string]any{"content": []map[string]any{{"type": "text", "text": string(b)}}},
						}), nil
					}
				}

				genID := "gen-" + uInfo.account + "-ok"
				mu.Lock()
				taskGenByAcc[uInfo.account] = genID
				mu.Unlock()
				b, _ := json.Marshal(map[string]any{
					"generationId":    genID,
					"creditsConsumed": 8.0,
				})
				return jsonResp(http.StatusOK, map[string]any{
					"jsonrpc": "2.0",
					"id":      rpcReq.ID,
					"result":  map[string]any{"content": []map[string]any{{"type": "text", "text": string(b)}}},
				}), nil

			case "query_tasks":
				qryHits[uInfo.account].Add(1)
				args, _ := rpcReq.Params["arguments"].(map[string]any)
				genID, _ := args["generationId"].(string)
				b, _ := json.Marshal(map[string]any{
					"generationId": genID,
					"status":       "COMPLETED",
					"works": []map[string]any{
						{"contentType": "image", "url": resultURL},
					},
				})
				return jsonResp(http.StatusOK, map[string]any{
					"jsonrpc": "2.0",
					"id":      rpcReq.ID,
					"result":  map[string]any{"content": []map[string]any{{"type": "text", "text": string(b)}}},
				}), nil
			}
		}
		return jsonResp(http.StatusBadRequest, map[string]any{"error": "unknown method"}), nil
	})

	prov, err := kling.NewProvider(ctx, kling.Config{
		Accounts: map[string]kling.AccountConfig{
			"kling-1": {Region: region},
			"kling-2": {Region: region},
		},
		Vault:              v,
		JournalPath:        dbPath,
		CapabilityCacheTTL: 60 * time.Second,
		Clock:              clock.Now,
		Transport:          transport,
	})
	if err != nil {
		t.Fatalf("kling.NewProvider: %v", err)
	}
	t.Cleanup(func() { _ = prov.Close() })

	eng := engine.New(sqll, map[string]adapter.ProviderAdapter{kling.ProviderName: prov}, engine.Config{
		JournalProviders:     map[string]bool{kling.ProviderName: true},
		PollInterval:         10 * time.Millisecond,
		ReconcileTimeout:     100 * time.Millisecond,
		PrepareCooldown:      5 * time.Minute,
		ThrottleCooldown:     90 * time.Second,
		DefaultEstimatedCost: 8.0,
		Clock:                clock.Now,
	})
	t.Cleanup(func() { _ = eng.Close(ctx) })

	return &realKlingHarness{
		provider:   prov,
		ledger:     sqll,
		engine:     eng,
		clock:      clock,
		whoAmIHits: whoHits,
		submitHits: subHits,
		queryHits:  qryHits,
		resultURL:  resultURL,
	}
}

func waitRealKlingJobDone(t *testing.T, eng *engine.Engine, jobID string) engine.Job {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		j, err := eng.Get(jobID)
		if err == nil && (j.Phase == domain.PhaseSucceeded || j.Phase == domain.PhaseFailed || j.Phase == domain.PhaseCanceled) {
			return j
		}
		time.Sleep(25 * time.Millisecond)
	}
	j, _ := eng.Get(jobID)
	t.Fatalf("timed out waiting for job %s terminal phase; current=%+v", jobID, j)
	return engine.Job{}
}

func TestStage4ARealKlingPreCommitSafeRejectionsFailOverWithoutDoubleDeduction(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name           string
		region         kling.Region
		first          klingSubmitBehavior
		wantCooldown1  bool
		wantCacheInval bool
	}{
		{
			name:   "point_not_enough_fails_over_cleanly",
			region: kling.RegionCN,
			first: klingSubmitBehavior{
				isToolErr: true,
				toolText:  "TASK.PointNotEnough",
			},
		},
		{
			name:   "http_401_invalidates_cache_and_fails_over",
			region: kling.RegionGlobal,
			first: klingSubmitBehavior{
				httpStatus: http.StatusUnauthorized,
				httpBody:   `{"error":"invalid_token"}`,
			},
			wantCacheInval: true,
		},
		{
			name:   "http_429_cools_down_account1_and_fails_over_to_account2",
			region: kling.RegionGlobal,
			first: klingSubmitBehavior{
				httpStatus: http.StatusTooManyRequests,
				httpBody:   `{"error":"rate limit exceeded"}`,
			},
			wantCooldown1: true,
		},
		{
			name:   "http_403_entitlement_invalidates_cache_and_fails_over",
			region: kling.RegionCN,
			first: klingSubmitBehavior{
				httpStatus: http.StatusForbidden,
				httpBody:   `{"error":"membership_required"}`,
			},
			wantCacheInval: true,
		},
		{
			name:   "tool_entitlement_precheck_fails_over",
			region: kling.RegionCN,
			first: klingSubmitBehavior{
				isToolErr:  true,
				toolText:   "Membership required for model",
				structured: map[string]any{"code": "ACCOUNT.MembershipRequired", "message": "Membership required for model"},
			},
			wantCacheInval: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := newRealKlingTwoAccountHarness(t, tc.region, tc.first, nil)

			job, err := h.engine.Submit(context.Background(), domain.JobSpec{
				IdempotencyKey: "idem-" + tc.name,
				Kind:           domain.MediaImage,
				Model:          "kling-image-v2",
				Prompt:         "mountain lake at dawn",
				RouteMode:      domain.RouteOrder,
			})
			if err != nil {
				t.Fatalf("Engine.Submit: %v", err)
			}

			done := waitRealKlingJobDone(t, h.engine, job.ID)
			if done.Phase != domain.PhaseSucceeded || done.AccountID != "kling-2" {
				t.Fatalf("expected failover success on kling-2, got phase=%s account=%s code=%s err=%s",
					done.Phase, done.AccountID, done.ErrorCode, done.ErrorText)
			}
			if len(done.MediaURLs) != 1 || done.MediaURLs[0] != h.resultURL {
				t.Fatalf("expected dynamic CDN URL %q preserved through Poll, got %v", h.resultURL, done.MediaURLs)
			}
			if h.submitHits["kling-1"].Load() != 1 || h.submitHits["kling-2"].Load() != 1 {
				t.Fatalf("expected 1 submit on kling-1 and 1 submit on kling-2, got k1=%d k2=%d",
					h.submitHits["kling-1"].Load(), h.submitHits["kling-2"].Load())
			}

			acc1 := findAccountSnapshot(t, h.ledger, "kling-1")
			acc2 := findAccountSnapshot(t, h.ledger, "kling-2")
			if acc1.Buckets[0].Remaining != 100 || !acc1.Buckets[0].KnownExact {
				t.Fatalf("expected zero deduction on rejected kling-1 (100 exact), got %+v", acc1.Buckets[0])
			}
			if acc2.Buckets[0].Remaining != 92 {
				t.Fatalf("expected single 8-credit deduction on committed kling-2 (92), got %+v", acc2.Buckets[0])
			}
			if !acc1.Enabled {
				t.Fatalf("pre-commit rejection must not disable kling-1: %+v", acc1)
			}
			if tc.wantCooldown1 {
				if acc1.Health.CooldownUntil == nil || !acc1.Health.RequiresProbe {
					t.Fatalf("expected HTTP 429 to place kling-1 into ThrottleCooldown with RequiresProbe, got %+v", acc1.Health)
				}
			} else if acc1.Health.CooldownUntil != nil || acc1.ConsecutiveFailures != 0 {
				t.Fatalf("expected zero penalty/cooldown on kling-1, got %+v", acc1)
			}

			if tc.wantCacheInval {
				beforeWho := h.whoAmIHits["kling-1"].Load()
				_, _ = h.provider.Prepare(context.Background(), "kling-1", domain.JobSpec{
					IdempotencyKey: "cache-probe-" + tc.name,
					Kind:           domain.MediaImage,
					Model:          "kling-image-v2",
					Prompt:         "cache check",
				})
				if h.whoAmIHits["kling-1"].Load() <= beforeWho {
					t.Fatalf("expected capability cache invalidated on kling-1 after %s", tc.name)
				}
			}
		})
	}
}

func TestStage4ARealKlingInvalidParamsReleasesJournalAndFailsFastWithoutCrossAccountRetry(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name  string
		first klingSubmitBehavior
	}{
		{
			name: "jsonrpc_minus_32602",
			first: klingSubmitBehavior{
				rpcCode: -32602,
				rpcMsg:  "Invalid params: aspect_ratio 99:1 is not supported",
			},
		},
		{
			name: "tool_invalid_parameter",
			first: klingSubmitBehavior{
				isToolErr:  true,
				toolText:   "Invalid parameter: duration_sec 999 out of range",
				structured: map[string]any{"code": "INVALID_PARAMETER", "message": "duration_sec 999 out of range"},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := newRealKlingTwoAccountHarness(t, kling.RegionCN, tc.first, nil)

			job, err := h.engine.Submit(context.Background(), domain.JobSpec{
				IdempotencyKey: "idem-invalid-" + tc.name,
				Kind:           domain.MediaImage,
				Model:          "kling-image-v2",
				Prompt:         "bad params test",
				RouteMode:      domain.RouteOrder,
			})
			if err != nil {
				t.Fatalf("Engine.Submit: %v", err)
			}

			done := waitRealKlingJobDone(t, h.engine, job.ID)
			if done.Phase != domain.PhaseFailed || done.ErrorCode != "invalid_parameter" {
				t.Fatalf("expected fail-fast invalid_parameter, got phase=%s code=%s err=%s",
					done.Phase, done.ErrorCode, done.ErrorText)
			}
			if h.submitHits["kling-1"].Load() != 1 || h.submitHits["kling-2"].Load() != 0 || h.whoAmIHits["kling-2"].Load() != 0 {
				t.Fatalf("invalid params must never retry on kling-2: k1Sub=%d k2Sub=%d k2Who=%d",
					h.submitHits["kling-1"].Load(), h.submitHits["kling-2"].Load(), h.whoAmIHits["kling-2"].Load())
			}
			acc1 := findAccountSnapshot(t, h.ledger, "kling-1")
			if acc1.Buckets[0].Remaining != 100 || !acc1.Buckets[0].KnownExact || acc1.ConsecutiveFailures != 0 || acc1.Health.CooldownUntil != nil {
				t.Fatalf("expected full refund and zero penalty on kling-1 after -32602, got %+v", acc1)
			}
		})
	}
}

func TestStage4ARealKlingUncertainErrorsAndTaskIDResponsesNeverFailover(t *testing.T) {
	t.Parallel()

	uncertainCases := []struct {
		name  string
		first klingSubmitBehavior
	}{
		{
			name:  "network_timeout",
			first: klingSubmitBehavior{rawErr: context.DeadlineExceeded},
		},
		{
			name:  "eof_disconnect",
			first: klingSubmitBehavior{rawErr: io.ErrUnexpectedEOF},
		},
		{
			name:  "http_500",
			first: klingSubmitBehavior{httpStatus: http.StatusInternalServerError, httpBody: "internal server error"},
		},
		{
			name:  "http_502",
			first: klingSubmitBehavior{httpStatus: http.StatusBadGateway, httpBody: "bad gateway"},
		},
		{
			name:  "http_503",
			first: klingSubmitBehavior{httpStatus: http.StatusServiceUnavailable, httpBody: "service unavailable"},
		},
		{
			name: "unknown_tool_error",
			first: klingSubmitBehavior{
				isToolErr: true,
				toolText:  `{"code":"TASK.UnknownInternal","message":"unexpected upstream state"}`,
			},
		},
		{
			name: "error_with_nonzero_credits_consumed",
			first: klingSubmitBehavior{
				httpStatus: http.StatusTooManyRequests,
				httpBody:   `{"code":429,"creditsConsumed":10}`,
			},
		},
	}

	for _, tc := range uncertainCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := newRealKlingTwoAccountHarness(t, kling.RegionCN, tc.first, nil)

			job, err := h.engine.Submit(context.Background(), domain.JobSpec{
				IdempotencyKey: "idem-uncertain-" + tc.name,
				Kind:           domain.MediaImage,
				Model:          "kling-image-v2",
				Prompt:         "uncertain safety check",
				RouteMode:      domain.RouteOrder,
			})
			if err != nil {
				t.Fatalf("Engine.Submit: %v", err)
			}

			done := waitRealKlingJobDone(t, h.engine, job.ID)
			if done.Phase != domain.PhaseFailed || done.ErrorCode != "submit_uncertain" {
				t.Fatalf("%s: expected PhaseFailed/submit_uncertain, got phase=%s code=%s err=%s",
					tc.name, done.Phase, done.ErrorCode, done.ErrorText)
			}
			if h.submitHits["kling-2"].Load() != 0 || h.whoAmIHits["kling-2"].Load() != 0 {
				t.Fatalf("%s: HARD ANTI-DOUBLE-DEDUCTION VIOLATION: failed over to kling-2 (who=%d sub=%d)",
					tc.name, h.whoAmIHits["kling-2"].Load(), h.submitHits["kling-2"].Load())
			}
		})
	}

	t.Run("error_carrying_taskId_commits_receipt_on_original_account_without_failover", func(t *testing.T) {
		t.Parallel()
		h := newRealKlingTwoAccountHarness(t, kling.RegionGlobal, klingSubmitBehavior{
			isToolErr:  true,
			toolText:   "TASK.PointNotEnough",
			structured: map[string]any{"taskId": "task-already-created-1", "creditsConsumed": 12.0},
		}, nil)

		job, err := h.engine.Submit(context.Background(), domain.JobSpec{
			IdempotencyKey: "idem-taskid-attached",
			Kind:           domain.MediaImage,
			Model:          "kling-image-v2",
			Prompt:         "attached taskId check",
			RouteMode:      domain.RouteOrder,
		})
		if err != nil {
			t.Fatalf("Engine.Submit: %v", err)
		}

		done := waitRealKlingJobDone(t, h.engine, job.ID)
		if done.Phase != domain.PhaseSucceeded || done.AccountID != "kling-1" {
			t.Fatalf("expected error carrying taskId to commit and poll on kling-1, got phase=%s account=%s code=%s err=%s",
				done.Phase, done.AccountID, done.ErrorCode, done.ErrorText)
		}
		if h.submitHits["kling-2"].Load() != 0 || h.whoAmIHits["kling-2"].Load() != 0 {
			t.Fatalf("must never touch kling-2 when kling-1 returned a taskId: who=%d sub=%d",
				h.whoAmIHits["kling-2"].Load(), h.submitHits["kling-2"].Load())
		}
		acc1 := findAccountSnapshot(t, h.ledger, "kling-1")
		if acc1.Buckets[0].Remaining != 88 {
			t.Fatalf("expected 12 credits settled on kling-1 (remaining=88), got %+v", acc1.Buckets[0])
		}
	})

	t.Run("all_accounts_429_finishes_with_rate_limited_not_submit_uncertain", func(t *testing.T) {
		t.Parallel()
		both429 := klingSubmitBehavior{
			httpStatus: http.StatusTooManyRequests,
			httpBody:   `{"error":"too many requests"}`,
		}
		h := newRealKlingTwoAccountHarness(t, kling.RegionGlobal, both429, &both429)

		job, err := h.engine.Submit(context.Background(), domain.JobSpec{
			IdempotencyKey: "idem-both-429",
			Kind:           domain.MediaImage,
			Model:          "kling-image-v2",
			Prompt:         "both rate limited",
			RouteMode:      domain.RouteOrder,
		})
		if err != nil {
			t.Fatalf("Engine.Submit: %v", err)
		}

		done := waitRealKlingJobDone(t, h.engine, job.ID)
		if done.Phase != domain.PhaseFailed || done.ErrorCode != "rate_limited" {
			t.Fatalf("expected ErrorCode=rate_limited (not submit_uncertain or flow_rate_limited), got phase=%s code=%s err=%s",
				done.Phase, done.ErrorCode, done.ErrorText)
		}
		if h.submitHits["kling-1"].Load() != 1 || h.submitHits["kling-2"].Load() != 1 {
			t.Fatalf("expected both accounts tried once before rate_limited terminal state")
		}
	})
}
