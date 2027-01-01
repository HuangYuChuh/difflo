package app

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/HuangYuChuh/difflo/internal/adapter/kling"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/engine"
	"github.com/HuangYuChuh/difflo/internal/gateway"
	"github.com/HuangYuChuh/difflo/internal/ledger"
	"github.com/HuangYuChuh/difflo/internal/mcp"
)

func TestDraftNeedsSeparateConfirmation(t *testing.T) {
	eng := engine.New(ledger.NewMemoryLedger(), nil, engine.DefaultConfig())
	defer eng.Close(t.Context())
	jobs := NewEngineJobService(eng)
	httpServer := gateway.NewServer("", "", gateway.WithJobService(jobs), gateway.WithMCPHandler(mcp.NewServer("", jobs)))
	post := func(path, body string) *httptest.ResponseRecorder {
		t.Helper()
		rec := httptest.NewRecorder()
		httpServer.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, path, strings.NewReader(body)))
		return rec
	}
	const path = "/v1/media/jobs/missing/finalize"
	for _, payload := range []string{`{}`, `{"confirm":false}`, `{"confirm":true,"source_work":"not-accepted"}`} {
		if got := post(path, payload); got.Code != http.StatusBadRequest {
			t.Fatalf("确认前或直接传入作品引用时应拒绝请求，收到 %d", got.Code)
		}
	}
	if got := post(path, `{"confirm":true}`); got.Code != http.StatusNotFound {
		t.Fatal("必须查询原始任务")
	}
	got := post("/mcp", `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{
		"name":"finalize_video_job","arguments":{"job_id":"missing","confirm":false}}}`)
	var rpc struct {
		Error *mcp.RPCError `json:"error"`
	}
	checkAccount(t, json.Unmarshal(got.Body.Bytes(), &rpc))
	if rpc.Error == nil || rpc.Error.Code != mcp.CodeInvalidParams {
		t.Fatal("MCP 必须显式确认")
	}
	resp := post("/v1/media/jobs", `{"kind":"video","model":"kling-video-v4_5_preview",
		"prompt":"日出","extra":{"kling_tool":"draft_to_final_video"}}`)
	if resp.Code != http.StatusBadRequest {
		t.Fatal("不能通过普通视频接口绕过确认")
	}
	job, err := eng.Submit(t.Context(), domain.JobSpec{
		Kind: domain.MediaVideo, Model: kling.PreviewModel, Prompt: "日出", Resolution: "480p",
	})
	checkAccount(t, err)
	got = post("/v1/media/jobs/"+job.ID+"/finalize", `{"confirm":true}`)
	if got.Code != http.StatusBadRequest {
		t.Fatal("没有有效回执的任务不能转成片")
	}
}
