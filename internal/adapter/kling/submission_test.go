package kling

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/mcpclient"
)

type throttleIndicator interface {
	IsTransientThrottle() bool
	ErrorCode() string
}

func TestOfficialCreditRejectionReleasesOnlyUnacceptedRequest(t *testing.T) {
	t.Parallel()
	j := openTestJournal(t, ":memory:")
	key := rand.Text()
	s := beginImage(t, j, key)
	_, err := s.Finish(t.Context(), nil, &mcpclient.RPCError{IsTool: true, Message: "TASK.PointNotEnough"})
	if !errors.Is(err, adapter.ErrSubmitRejectedBeforeCommit) || !errors.Is(err, adapter.ErrCandidateIneligible) {
		t.Fatal("明确未建单的余额拒绝应允许切换账号", err)
	}
	retry := beginImage(t, j, key)
	if retry.TaskTraceID() == s.TaskTraceID() {
		t.Fatal("新尝试必须独立记录")
	}
	if err := s.MarkUncertain(t.Context()); !errors.Is(err, ErrJournalConflict) {
		t.Fatal("过期提交不能锁定新的尝试", err)
	}
}

func TestInterruptedSubmissionBlocksFurtherAttempts(t *testing.T) {
	t.Parallel()
	j := openTestJournal(t, ":memory:")
	key := rand.Text()
	s := beginImage(t, j, key)
	_, err := s.Finish(t.Context(), nil, context.DeadlineExceeded)
	if !errors.Is(err, ErrSubmitUncertain) || errors.Is(err, adapter.ErrSubmitRejectedBeforeCommit) {
		t.Fatal("超时不得释放提交记录")
	}
	rec, err := j.Lookup(t.Context(), RegionCN, t.Name(), key)
	if err != nil || rec.State != JournalUncertainLocked {
		t.Fatal("超时后没有锁定提交", err)
	}
}

func TestRejectionCannotOverrideReceipt(t *testing.T) {
	t.Parallel()
	j := openTestJournal(t, ":memory:")
	key := rand.Text()
	s := beginImage(t, j, key)
	id := s.TaskTraceID().String()
	raw, err := json.Marshal(map[string]any{"generationId": id, "code": insufficientCredits})
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := s.Finish(t.Context(), raw, nil)
	if err != nil || receipt.UpstreamJobID != "cn:"+id || receipt.AccountID != t.Name() || receipt.CreditCostKnown {
		t.Fatal("有编号时必须绑定原账号，没有费用字段时不得猜测扣费", err)
	}
	rec, err := j.Lookup(t.Context(), RegionCN, t.Name(), key)
	if err != nil || rec.GenerationID != id || rec.TaskTraceID.String() != receipt.TaskTraceID {
		t.Fatal("原始回执未持久化", err)
	}
}

func TestConflictingToolEvidencePreservesReceipt(t *testing.T) {
	t.Parallel()
	j := openTestJournal(t, ":memory:")
	key := rand.Text()
	s := beginImage(t, j, key)
	id := s.TaskTraceID().String()
	raw, err := json.Marshal(map[string]any{"generationId": id, "creditsConsumed": 24})
	if err != nil {
		t.Fatal(err)
	}
	rejection := &mcpclient.RPCError{IsTool: true, Message: insufficientCredits, StructuredContent: raw}
	r, err := s.Finish(t.Context(), nil, rejection)
	if err != nil || r.UpstreamJobID != "cn:"+id || !r.CreditCostKnown || r.CreditCost != 24 {
		t.Fatal("结构化回执必须优先于文本拒绝", err)
	}
	if _, err := j.RecordInFlight(t.Context(), RegionCN, "other", key, "text_to_image", "kling-image-v4_0"); !errors.Is(err, ErrAlreadyRecorded) {
		t.Fatal("冲突不得释放提交权", err)
	}
}

func TestChargeOrConflictingIDsPreventFailover(t *testing.T) {
	t.Parallel()
	j := openTestJournal(t, ":memory:")
	for _, evidence := range []map[string]any{
		{"creditsConsumed": 24},
		{"credits_consumed": 12},
		{"status": "QUEUING"},
		{"generationId": rand.Text(), "generation_id": rand.Text()},
		{"taskId": rand.Text(), "task_id": rand.Text()},
		{"generationId": rand.Text(), "taskId": rand.Text()},
	} {
		key := rand.Text()
		s := beginImage(t, j, key)
		raw, err := json.Marshal(evidence)
		if err != nil {
			t.Fatal(err)
		}
		_, err = s.Finish(t.Context(), nil, &mcpclient.RPCError{
			Message: insufficientCredits, IsTool: true, StructuredContent: raw,
		})
		if !errors.Is(err, ErrSubmitUncertain) || errors.Is(err, adapter.ErrSubmitRejectedBeforeCommit) {
			t.Fatalf("扣费、排队或冲突编号必须阻止换号: evidence=%v err=%v", evidence, err)
		}
	}
}

func TestStage4APreCommitSafeRejectionContractTable(t *testing.T) {
	t.Parallel()

	type wantDisposition uint8
	const (
		wantIneligible wantDisposition = iota
		wantThrottle
		wantInvalidSpec
	)

	cases := []struct {
		name            string
		raw             []byte
		callErr         error
		want            wantDisposition
		wantInvalidate  bool
		forbiddenSecret string
	}{
		{
			name:    "point_not_enough_plain_tool_error",
			callErr: &mcpclient.RPCError{IsTool: true, Message: "TASK.PointNotEnough"},
			want:    wantIneligible,
		},
		{
			name: "point_not_enough_json_result_with_zero_credits",
			raw:  []byte(`{"code":"TASK.PointNotEnough","creditsConsumed":0,"message":"insufficient balance"}`),
			want: wantIneligible,
		},
		{
			name: "point_not_enough_dual_text_and_structured",
			callErr: &mcpclient.RPCError{
				IsTool:            true,
				Message:           "TASK.PointNotEnough: insufficient points",
				StructuredContent: json.RawMessage(`{"errorCode":"TASK.PointNotEnough","message":"insufficient points"}`),
			},
			want: wantIneligible,
		},
		{
			name: "http_401_unauthorized_invalidates_cache_and_fails_over",
			callErr: &mcpclient.HTTPError{
				StatusCode: http.StatusUnauthorized,
				Operation:  "text_to_video",
				Body:       `{"error":"invalid_token","detail":"Bearer secret_oauth_tok_401_xyz"}`,
			},
			want:            wantIneligible,
			wantInvalidate:  true,
			forbiddenSecret: "secret_oauth_tok_401_xyz",
		},
		{
			name: "tool_auth_expired_precheck",
			callErr: &mcpclient.RPCError{
				IsTool:            true,
				Message:           `{"code":"AUTH.TokenExpired","message":"OAuth token expired"}`,
				StructuredContent: json.RawMessage(`{"code":"AUTH.TokenExpired","message":"OAuth token expired"}`),
			},
			want:           wantIneligible,
			wantInvalidate: true,
		},
		{
			name: "http_429_too_many_requests_cools_down_and_fails_over",
			callErr: &mcpclient.HTTPError{
				StatusCode: http.StatusTooManyRequests,
				Operation:  "text_to_image",
				Body:       `{"error":"rate limit exceeded"}`,
			},
			want: wantThrottle,
		},
		{
			name: "tool_explicit_rate_limited_precheck",
			callErr: &mcpclient.RPCError{
				IsTool:  true,
				Message: `{"code":"TASK.RateLimited","message":"Too many requests"}`,
			},
			want: wantThrottle,
		},
		{
			name: "jsonrpc_minus_32602_protocol_error",
			callErr: &mcpclient.RPCError{
				Code:    -32602,
				Message: "Invalid params: duration must be 5 or 10",
			},
			want: wantInvalidSpec,
		},
		{
			name: "jsonrpc_minus_32602_numeric_code_in_tool_json",
			callErr: &mcpclient.RPCError{
				IsTool:  true,
				Code:    -32602,
				Message: `{"code":-32602,"message":"invalid aspect_ratio 21:3"}`,
			},
			want: wantInvalidSpec,
		},
		{
			name: "tool_invalid_parameter_schema_rejection",
			callErr: &mcpclient.RPCError{
				IsTool:            true,
				Message:           "Invalid parameter: resolution 16k is unsupported",
				StructuredContent: json.RawMessage(`{"code":"INVALID_PARAMETER","message":"resolution 16k is unsupported"}`),
			},
			want: wantInvalidSpec,
		},
		{
			name: "http_403_forbidden_entitlement_invalidates_cache_and_fails_over",
			callErr: &mcpclient.HTTPError{
				StatusCode: http.StatusForbidden,
				Operation:  "text_to_audio",
				Body:       `{"error":"insufficient_scope","message":"audio capability not enabled"}`,
			},
			want:           wantIneligible,
			wantInvalidate: true,
		},
		{
			name: "tool_membership_entitlement_precheck_rejection",
			callErr: &mcpclient.RPCError{
				IsTool:            true,
				Message:           "Membership required for 1080p mode",
				StructuredContent: json.RawMessage(`{"code":"ACCOUNT.MembershipRequired","message":"Membership required for 1080p mode"}`),
			},
			want:           wantIneligible,
			wantInvalidate: true,
		},
		{
			name: "tool_capability_not_enabled_chinese_message",
			callErr: &mcpclient.RPCError{
				IsTool:  true,
				Message: "当前账号权益未开通该模型能力",
			},
			want:           wantIneligible,
			wantInvalidate: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			j := openTestJournal(t, ":memory:")
			key := rand.Text()
			s, rErr := j.RecordInFlight(t.Context(), RegionCN, "studio-1", key, "text_to_image", "kling-image-v4_0")
			if rErr != nil {
				t.Fatal(rErr)
			}
			var invalidated atomic.Int32
			s.onInvalidate = func() { invalidated.Add(1) }

			receipt, err := s.Finish(t.Context(), tc.raw, tc.callErr)
			if receipt.UpstreamJobID != "" {
				t.Fatalf("expected empty receipt on pre-commit rejection, got %+v", receipt)
			}
			if !errors.Is(err, adapter.ErrSubmitRejectedBeforeCommit) {
				t.Fatalf("expected ErrSubmitRejectedBeforeCommit, got %v", err)
			}
			if errors.Is(err, ErrSubmitUncertain) || errors.Is(err, adapter.ErrSubmitUncertain) {
				t.Fatalf("pre-commit rejection must not wrap ErrSubmitUncertain: %v", err)
			}
			if tc.forbiddenSecret != "" && strings.Contains(err.Error(), tc.forbiddenSecret) {
				t.Fatalf("error message leaked secret %q: %s", tc.forbiddenSecret, err.Error())
			}

			switch tc.want {
			case wantIneligible:
				if !errors.Is(err, adapter.ErrCandidateIneligible) {
					t.Fatalf("expected ErrCandidateIneligible, got %v", err)
				}
			case wantThrottle:
				var ti throttleIndicator
				if !errors.As(err, &ti) || !ti.IsTransientThrottle() || ti.ErrorCode() != "rate_limited" {
					t.Fatalf("expected transient throttle error with code rate_limited, got %T: %v", err, err)
				}
			case wantInvalidSpec:
				if !errors.Is(err, adapter.ErrInvalidSpec) {
					t.Fatalf("expected ErrInvalidSpec, got %v", err)
				}
			}

			if tc.wantInvalidate && invalidated.Load() != 1 {
				t.Fatalf("expected capability cache invalidation once, got %d", invalidated.Load())
			}
			if !tc.wantInvalidate && invalidated.Load() != 0 {
				t.Fatalf("unexpected capability cache invalidation: %d", invalidated.Load())
			}

			if _, lookupErr := j.Lookup(t.Context(), RegionCN, "studio-1", key); !errors.Is(lookupErr, sql.ErrNoRows) {
				t.Fatalf("expected journal row released (sql.ErrNoRows), got %v", lookupErr)
			}
		})
	}
}

func TestStage4AHardSafetyInvariantsNeverFailoverTable(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name          string
		raw           []byte
		callErr       error
		wantCommitted string
	}{
		{
			name:    "timeout_deadline_exceeded",
			callErr: context.DeadlineExceeded,
		},
		{
			name:    "context_canceled",
			callErr: context.Canceled,
		},
		{
			name:    "eof_disconnect",
			callErr: io.ErrUnexpectedEOF,
		},
		{
			name:    "http_500_internal_error",
			callErr: &mcpclient.HTTPError{StatusCode: http.StatusInternalServerError, Operation: "text_to_video", Body: `{"code":"TASK.PointNotEnough"}`},
		},
		{
			name:    "http_502_bad_gateway",
			callErr: &mcpclient.HTTPError{StatusCode: http.StatusBadGateway, Operation: "text_to_video", Body: "Bad Gateway"},
		},
		{
			name:    "http_503_service_unavailable",
			callErr: &mcpclient.HTTPError{StatusCode: http.StatusServiceUnavailable, Operation: "text_to_video", Body: "Service Unavailable"},
		},
		{
			name:    "http_404_session_expired_on_non_idempotent_submit",
			callErr: &mcpclient.HTTPError{StatusCode: http.StatusNotFound, Operation: "text_to_video", Body: `{"error":"session expired"}`},
		},
		{
			name:    "jsonrpc_minus_32603_internal_error",
			callErr: &mcpclient.RPCError{Code: -32603, Message: "Internal error"},
		},
		{
			name:    "service_temporarily_unavailable_english_even_with_429_code",
			callErr: &mcpclient.RPCError{IsTool: true, Message: `{"code":"429","message":"service is temporarily unavailable"}`},
		},
		{
			name:    "service_temporarily_unavailable_chinese_even_with_point_not_enough",
			callErr: &mcpclient.RPCError{IsTool: true, Message: `{"code":"TASK.PointNotEnough","message":"服务暂时不可用，请稍后重试"}`},
		},
		{
			name:    "unknown_tool_error",
			callErr: &mcpclient.RPCError{IsTool: true, Message: `{"code":"TASK.InternalBusy","message":"worker busy"}`},
		},
		{
			name: "malformed_json_payload",
			raw:  []byte(`{"code":"TASK.PointNotEnough"`),
		},
		{
			name: "empty_json_object_200",
			raw:  []byte(`{}`),
		},
		{
			name: "conflicting_dual_rejection_and_unknown_error",
			callErr: &mcpclient.RPCError{
				IsTool:            true,
				Message:           "TASK.PointNotEnough",
				StructuredContent: json.RawMessage(`{"code":"INTERNAL_ERROR","message":"upstream timeout"}`),
			},
		},
		{
			name: "http_429_with_nonzero_credits_consumed_locks_uncertain",
			callErr: &mcpclient.HTTPError{
				StatusCode: http.StatusTooManyRequests,
				Operation:  "text_to_video",
				Body:       `{"code":"429","creditsConsumed":10}`,
			},
		},
		{
			name: "minus_32602_with_nonzero_nested_credits_consumed_locks_uncertain",
			callErr: &mcpclient.RPCError{
				Code:    -32602,
				Message: `{"code":-32602,"data":{"credits_consumed":5}}`,
			},
		},
		{
			name: "plain_text_error_mentioning_taskId_locks_uncertain",
			callErr: &mcpclient.RPCError{
				Code:    -32602,
				Message: "Invalid params after taskId=998877 created",
			},
		},
		{
			name: "taskId_field_commits_receipt_even_with_error_code",
			callErr: &mcpclient.RPCError{
				IsTool:            true,
				Message:           "Invalid parameter warning",
				StructuredContent: json.RawMessage(`{"taskId":"task-777","code":"INVALID_PARAMETER","creditsConsumed":15}`),
			},
			wantCommitted: "task-777",
		},
		{
			name:          "task_id_snake_case_commits_receipt",
			raw:           []byte(`{"task_id":"task-snake-888","credits_consumed":0}`),
			wantCommitted: "task-snake-888",
		},
		{
			name: "nested_data_generationId_commits_receipt_even_on_http_429",
			callErr: &mcpclient.HTTPError{
				StatusCode: http.StatusTooManyRequests,
				Operation:  "text_to_video",
				Body:       `{"code":429,"data":{"generationId":"gen-nested-429"}}`,
			},
			wantCommitted: "gen-nested-429",
		},
		{
			name: "valid_json_message_mentioning_taskId_locks_uncertain",
			callErr: &mcpclient.RPCError{
				IsTool:  true,
				Message: `{"code":"INVALID_PARAMETER","message":"failed after taskId=998811 was created"}`,
			},
		},
		{
			name: "valid_json_message_mentioning_creditsConsumed_locks_uncertain",
			callErr: &mcpclient.HTTPError{
				StatusCode: http.StatusTooManyRequests,
				Operation:  "text_to_video",
				Body:       `{"code":429,"message":"aborted after creditsConsumed=10"}`,
			},
		},
		{
			name: "deeply_nested_json_exceeding_depth_16_locks_uncertain",
			callErr: &mcpclient.RPCError{
				IsTool:  true,
				Message: `{"code":"TASK.PointNotEnough","a":{"a":{"a":{"a":{"a":{"a":{"a":{"a":{"a":{"a":{"a":{"a":{"a":{"a":{"a":{"a":{"a":{"taskId":"deep-task-17"}}}}}}}}}}}}}}}}}}`,
			},
		},
		{
			name: "minus_32602_with_conflicting_internal_error_code_locks_uncertain",
			callErr: &mcpclient.RPCError{
				Code:    -32602,
				Message: `{"code":"INTERNAL_ERROR","message":"backend crashed"}`,
			},
		},
		{
			name: "http_429_with_conflicting_internal_error_code_locks_uncertain",
			callErr: &mcpclient.HTTPError{
				StatusCode: http.StatusTooManyRequests,
				Operation:  "text_to_video",
				Body:       `{"code":"INTERNAL_ERROR","message":"upstream worker crashed"}`,
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			j := openTestJournal(t, ":memory:")
			key := rand.Text()
			s, rErr := j.RecordInFlight(t.Context(), RegionCN, "studio-1", key, "text_to_image", "kling-image-v4_0")
			if rErr != nil {
				t.Fatal(rErr)
			}

			receipt, err := s.Finish(t.Context(), tc.raw, tc.callErr)
			if errors.Is(err, adapter.ErrSubmitRejectedBeforeCommit) {
				t.Fatalf("HARD INVARIANT VIOLATION: %s returned ErrSubmitRejectedBeforeCommit (%v)", tc.name, err)
			}

			rec, lookupErr := j.Lookup(t.Context(), RegionCN, "studio-1", key)
			if lookupErr != nil {
				t.Fatalf("%s: journal record disappeared (%v)", tc.name, lookupErr)
			}

			if tc.wantCommitted != "" {
				if receipt.UpstreamJobID != "cn:"+tc.wantCommitted || rec.State != JournalSubmitted || rec.GenerationID != tc.wantCommitted {
					t.Fatalf("%s: expected committed receipt %q, got receipt=%+v rec=%+v err=%v", tc.name, tc.wantCommitted, receipt, rec, err)
				}
			} else {
				if !errors.Is(err, ErrSubmitUncertain) || rec.State != JournalUncertainLocked {
					t.Fatalf("%s: expected ErrSubmitUncertain + JournalUncertainLocked, got err=%v state=%s", tc.name, err, rec.State)
				}
			}

			if _, dupErr := j.RecordInFlight(t.Context(), RegionCN, "second-account", key, "text_to_image", "kling-image-v4_0"); !errors.Is(dupErr, ErrAlreadyRecorded) {
				t.Fatalf("%s: expected ErrAlreadyRecorded blocking cross-account retry, got %v", tc.name, dupErr)
			}
		})
	}
}
