package app

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/engine"
	"github.com/HuangYuChuh/difflo/internal/gateway"
	"github.com/HuangYuChuh/difflo/internal/mcp"
	"github.com/HuangYuChuh/difflo/internal/staging"
)

func stageRepoIcon(t *testing.T, store staging.AssetStore) (staging.AssetMeta, []byte) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("..", "..", ".github", "assets", "difflo-icon.png"))
	if err != nil {
		t.Fatal(err)
	}
	meta, err := store.Save(t.Context(), "difflo-icon.png", "image/png", data)
	if err != nil {
		t.Fatal(err)
	}
	return meta, data
}

func readGatewayResponse(t *testing.T, client *http.Client, method, target string, body io.Reader) []byte {
	t.Helper()
	req, err := http.NewRequest(method, target, body)
	if err != nil {
		t.Fatal(err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Host = "untrusted.example:9999"
	req.Header.Set("X-Forwarded-Host", "untrusted.example")
	req.Header.Set("X-Forwarded-Proto", "https")

	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("%s %s: HTTP %d", method, target, resp.StatusCode)
	}

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func mediaJobRequest(t *testing.T, id string) []byte {
	t.Helper()
	payload, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "tools/call",
		"params": map[string]any{"name": mcp.ToolGetMediaJob, "arguments": map[string]string{"job_id": id}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return append(payload, '\n')
}

func decodeMediaJob(t *testing.T, body []byte) gateway.JobRecord {
	t.Helper()
	var envelope struct {
		Result struct {
			IsError           bool              `json:"isError"`
			StructuredContent gateway.JobRecord `json:"structuredContent"`
		} `json:"result"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		t.Fatalf("unmarshal mcp response: %v (%s)", err, string(body))
	}
	if envelope.Result.IsError {
		t.Fatalf("mcp get_media_job returned error: %s", string(body))
	}
	return envelope.Result.StructuredContent
}

func TestRewriteLocalAssetURLs(t *testing.T) {
	meta, _ := stageRepoIcon(t, staging.NewMemoryAssetStore())
	assetPath := assetURLPathPrefix + meta.AssetID
	httpScheme := "http://"
	httpsScheme := "https://"
	base := httpsScheme + "media.difflo.example/difflo/"
	wantBase := httpsScheme + "media.difflo.example/difflo"
	baseFn := func() string { return base }

	userInfoURL := (&url.URL{
		Scheme: "http",
		User:   url.UserPassword("alice", "pw"),
		Host:   "127.0.0.1:41234",
		Path:   assetPath,
	}).String()

	cases := []struct {
		name string
		in   string
		fn   func() string
		want string
	}{
		{"relative_with_base", assetPath, baseFn, wantBase + assetPath},
		{"relative_without_base", assetPath, func() string { return "" }, assetPath},
		{"ipv4_loopback_old_port", httpScheme + "127.0.0.1:41234" + assetPath, baseFn, wantBase + assetPath},
		{"ipv6_loopback_old_port", httpScheme + "[::1]:41234" + assetPath, baseFn, wantBase + assetPath},
		{"ipv4_mapped_ipv6_loopback", httpScheme + "[::ffff:127.0.0.1]:41234" + assetPath, baseFn, wantBase + assetPath},
		{"https_loopback_old_port", httpsScheme + "127.0.0.1:41234" + assetPath, baseFn, wantBase + assetPath},
		{"localhost_old_port", httpScheme + "localhost:41234" + assetPath, baseFn, wantBase + assetPath},
		{"loopback_to_empty_base", httpScheme + "127.0.0.1:41234" + assetPath, func() string { return "" }, assetPath},
		{"third_party_host", httpsScheme + "cdn.difflo.example" + assetPath, baseFn, httpsScheme + "cdn.difflo.example" + assetPath},
		{"non_loopback_lan_ip", httpScheme + "192.168.1.20:3426" + assetPath, baseFn, httpScheme + "192.168.1.20:3426" + assetPath},
		{"signed_query_param", httpScheme + "127.0.0.1:41234" + assetPath + "?sig=value", baseFn, httpScheme + "127.0.0.1:41234" + assetPath + "?sig=value"},
		{"bare_trailing_question_mark", httpScheme + "127.0.0.1:41234" + assetPath + "?", baseFn, httpScheme + "127.0.0.1:41234" + assetPath + "?"},
		{"bare_trailing_hash", httpScheme + "127.0.0.1:41234" + assetPath + "#", baseFn, httpScheme + "127.0.0.1:41234" + assetPath + "#"},
		{"percent_encoded_path", httpScheme + "127.0.0.1:41234" + assetURLPathPrefix + "ast%5f0123456789abcdef01234567", baseFn, httpScheme + "127.0.0.1:41234" + assetURLPathPrefix + "ast%5f0123456789abcdef01234567"},
		{"fragment_preserved", httpScheme + "127.0.0.1:41234" + assetPath + "#part", baseFn, httpScheme + "127.0.0.1:41234" + assetPath + "#part"},
		{"userinfo_preserved", userInfoURL, baseFn, userInfoURL},
		{"other_prefix_on_loopback", httpScheme + "127.0.0.1:41234/other" + assetPath, baseFn, httpScheme + "127.0.0.1:41234/other" + assetPath},
		{"invalid_asset_id", httpScheme + "127.0.0.1:41234" + assetURLPathPrefix + "not-valid", baseFn, httpScheme + "127.0.0.1:41234" + assetURLPathPrefix + "not-valid"},
		{"relative_invalid_id", assetURLPathPrefix + "not-valid", baseFn, assetURLPathPrefix + "not-valid"},
		{"nil_base_fn_passthrough", httpScheme + "127.0.0.1:41234" + assetPath, nil, httpScheme + "127.0.0.1:41234" + assetPath},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			svc := &EngineJobService{baseURLFn: tc.fn}
			rec := svc.record(engine.Job{MediaURLs: []string{tc.in}})
			if rec.MediaURLs[0] != tc.want || rec.Assets[0].URL != tc.want {
				t.Fatalf("作品链接为 %q 和 %q，期望 %q", rec.MediaURLs[0], rec.Assets[0].URL, tc.want)
			}
		})
	}
}

func TestHistoricalLocalAssetURLsFollowCurrentPortAndPublicBaseURL(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "difflo.db")
	assetsDir := filepath.Join(tmpDir, "assets")

	store, err := staging.NewFileAssetStore(assetsDir)
	if err != nil {
		t.Fatalf("NewFileAssetStore: %v", err)
	}
	meta, iconBytes := stageRepoIcon(t, store)
	assetPath := assetURLPathPrefix + meta.AssetID
	listen := func() net.Listener {
		t.Helper()
		ln, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = ln.Close() })
		return ln
	}
	// 同时绑定两个端口，避免操作系统在重启时复用原端口。
	first, next := listen(), listen()
	oldURL := "http://" + first.Addr().String() + assetPath

	jobStore, err := engine.NewSQLiteJobStore(dbPath)
	if err != nil {
		t.Fatalf("NewSQLiteJobStore: %v", err)
	}
	// 记录实际存入本地素材库的图片，只保留历史查询所需的字段。
	jobID := meta.AssetID
	if err := jobStore.Save(ctx, engine.Job{
		ID:        jobID,
		Spec:      domain.JobSpec{Kind: domain.MediaImage},
		Phase:     domain.PhaseSucceeded,
		MediaURLs: []string{oldURL},
		CreatedAt: meta.CreatedAt,
		UpdatedAt: meta.CreatedAt,
	}); err != nil {
		_ = jobStore.Close()
		t.Fatalf("seed historical job: %v", err)
	}
	if err := jobStore.Close(); err != nil {
		t.Fatalf("close seed jobStore: %v", err)
	}

	buildRT := func(addr, publicBaseURL string) *Runtime {
		t.Helper()
		s, err := staging.NewFileAssetStore(assetsDir)
		if err != nil {
			t.Fatalf("NewFileAssetStore: %v", err)
		}
		rt, err := Build(Config{
			Addr:          addr,
			PublicBaseURL: publicBaseURL,
			DBPath:        dbPath,
			AssetStore:    s,
			Adapters:      map[string]adapter.ProviderAdapter{},
		})
		if err != nil {
			t.Fatalf("Build: %v", err)
		}
		return rt
	}

	client := &http.Client{Transport: &http.Transport{}, Timeout: 5 * time.Second}
	defer client.CloseIdleConnections()

	assertChannels := func(t *testing.T, rt *Runtime, listenBase, wantBase string) {
		t.Helper()
		wantURL := wantBase + assetPath

		jobURL := listenBase + "/v1/media/jobs/" + jobID
		var restRec gateway.JobRecord
		if err := json.Unmarshal(readGatewayResponse(t, client, http.MethodGet, jobURL, nil), &restRec); err != nil {
			t.Fatal(err)
		}
		if len(restRec.MediaURLs) != 1 || restRec.MediaURLs[0] != wantURL {
			t.Fatalf("REST media_urls = %v, want [%q]", restRec.MediaURLs, wantURL)
		}
		if len(restRec.Assets) != 1 || restRec.Assets[0].URL != wantURL {
			t.Fatalf("REST assets = %+v, want url %q", restRec.Assets, wantURL)
		}

		events := readGatewayResponse(t, client, http.MethodGet, jobURL+"/events", nil)
		expected, err := json.Marshal(gateway.JobEventFromRecord(&restRec, 1))
		if err != nil || !bytes.Contains(events, expected) {
			t.Fatalf("SSE 终态与查询记录不同，错误 %v", err)
		}
		payload := bytes.NewReader(mediaJobRequest(t, jobID))
		result := readGatewayResponse(t, client, http.MethodPost, listenBase+"/mcp", payload)
		if !reflect.DeepEqual(decodeMediaJob(t, result), restRec) {
			t.Fatal("MCP 与 REST 查询记录不同")
		}

		raw, err := rt.Engine.Get(jobID)
		if err != nil || len(raw.MediaURLs) != 1 || raw.MediaURLs[0] != oldURL {
			t.Fatalf("expected persisted URL unchanged in DB (%q), got %v (err=%v)", oldURL, raw.MediaURLs, err)
		}
	}

	prefix := "https://media.difflo.example/difflo"
	for _, tc := range []struct {
		name   string
		ln     net.Listener
		public string
	}{
		{"original", first, ""},
		{"new_port", next, ""},
		{"proxy_prefix", listen(), prefix},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := "http://" + tc.ln.Addr().String()
			public := tc.public
			if public != "" {
				public += "/"
			}
			rt := buildRT("127.0.0.1:0", public)
			done := make(chan error, 1)
			go func() { done <- rt.Serve(tc.ln) }()
			t.Cleanup(func() {
				if err := rt.Close(ctx); err != nil {
					t.Error(err)
				}
				if err := <-done; err != http.ErrServerClosed {
					t.Errorf("网关异常退出 %v", err)
				}
			})
			if tc.public != "" {
				assertChannels(t, rt, base, tc.public)
				return
			}
			assertChannels(t, rt, base, base)
			resp, err := client.Get(base + assetPath)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			got, err := io.ReadAll(resp.Body)
			if err != nil || resp.StatusCode != http.StatusOK || !bytes.Equal(got, iconBytes) {
				t.Fatalf("下载的图片与原文件不同，HTTP %d，错误 %v", resp.StatusCode, err)
			}
		})
	}

	stdio := buildRT(DefaultAddr, "")
	defer func() {
		if err := stdio.Close(ctx); err != nil {
			t.Error(err)
		}
	}()
	local, err := stdio.JobService.GetJob(ctx, jobID)
	if err != nil {
		t.Fatalf("stdio GetJob: %v", err)
	}
	if len(local.MediaURLs) != 1 || local.MediaURLs[0] != assetPath {
		t.Fatalf("unbound runtime media_urls = %v, want [%q]", local.MediaURLs, assetPath)
	}
	if len(local.Assets) != 1 || local.Assets[0].URL != assetPath {
		t.Fatalf("unbound runtime assets = %+v, want url %q", local.Assets, assetPath)
	}

	var outBuf bytes.Buffer
	input := bytes.NewReader(mediaJobRequest(t, jobID))
	if err := stdio.MCP.ServeStdio(ctx, input, &outBuf); err != nil {
		t.Fatalf("ServeStdio: %v", err)
	}
	if !reflect.DeepEqual(decodeMediaJob(t, outBuf.Bytes()), *local) {
		t.Fatal("MCP 标准输入输出与本地查询结果不同")
	}
}
