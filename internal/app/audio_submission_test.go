package app

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/adapter/kling"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/engine"
	"github.com/HuangYuChuh/difflo/internal/gateway"
	"github.com/HuangYuChuh/difflo/internal/ledger"
	"github.com/HuangYuChuh/difflo/internal/mcp"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

// 用空凭据库验证 REST 和 MCP 接受任务后均在可灵登录检查停止。
func TestAudioSubmissionWithoutLogin(t *testing.T) {
	ctx := t.Context()
	key := make([]byte, vault.AES256KeySize)
	_, err := rand.Read(key)
	checkAccount(t, err)
	v, err := vault.NewMemoryVault(key)
	clear(key)
	checkAccount(t, err)
	p, err := kling.NewProvider(ctx, kling.Config{
		Vault: v, JournalPath: ":memory:",
		Accounts: map[string]kling.AccountConfig{t.Name(): {Region: kling.RegionCN}},
	})
	checkAccount(t, err)
	defer p.Close()
	l := ledger.NewMemoryLedger()
	checkAccount(t, l.UpsertAccount(ctx, toAccountState(klingAccount(t.Name()), p)))
	eng := engine.New(l, map[string]adapter.ProviderAdapter{p.Name(): p}, engine.DefaultConfig())
	defer eng.Close(ctx)
	jobs := NewEngineJobService(eng)
	gw := gateway.NewServer("", "", gateway.WithJobService(jobs), gateway.WithMCPHandler(mcp.NewServer("", jobs)))
	post := func(path, payload string, code int, result any) {
		t.Helper()
		rec := httptest.NewRecorder()
		gw.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, path, bytes.NewBufferString(payload)))
		if rec.Code != code {
			t.Fatalf("HTTP %d: %s", rec.Code, rec.Body)
		}
		checkAccount(t, json.Unmarshal(rec.Body.Bytes(), result))
	}
	var job gateway.JobRecord
	post("/v1/media/jobs", `{"kind":"audio","model":"kling-audio-v1_0","prompt":"雨声","idempotency_key":"rain"}`, http.StatusAccepted, &job)
	var rpc struct {
		Result struct {
			Job mcp.SubmitJobOutput `json:"structuredContent"`
		}
	}
	post("/mcp", `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"submit_audio_job",
		"arguments":{"model":"kling-audio-v1_0","prompt":"雨声","idempotency_key":"rain"}}}`, http.StatusOK, &rpc)
	if job.JobID == "" || job.JobID != rpc.Result.Job.JobID || rpc.Result.Job.Kind != domain.MediaAudio {
		t.Fatal("REST 与 MCP 未识别同一音频任务")
	}
	ch, stop, err := eng.Subscribe(job.JobID)
	checkAccount(t, err)
	defer stop()
	timeout := time.After(3 * time.Second)
	for {
		select {
		case ev, ok := <-ch:
			if !ok || gateway.IsTerminalPhase(ev.Phase) {
				final, err := eng.Get(job.JobID)
				checkAccount(t, err)
				if final.Phase != domain.PhaseFailed || final.SubmitAttempted || final.Receipt != nil || len(final.Attempts) != 1 {
					t.Fatal("未登录的账号必须在唯一一次准备阶段停止", final.Phase, final.ErrorCode)
				}
				return
			}
		case <-timeout:
			t.Fatal("任务没有停止")
		}
	}
}
