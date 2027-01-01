package app

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/HuangYuChuh/difflo/internal/adapter/flow"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/staging"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

func TestFlowUpsample2K4KBase64AndURLPersistedEndToEnd(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	key := make([]byte, vault.AES256KeySize)
	for i := range key {
		key[i] = byte(i + 10)
	}
	v, err := vault.NewMemoryVault(key)
	if err != nil {
		t.Fatalf("NewMemoryVault: %v", err)
	}
	now := time.Now().UTC()
	if _, _, err := flow.SaveSession(v, flow.SessionRecord{
		AccountID: "flow-e2e",
		Email:     "e2e@example.com",
		Cookies: []flow.StoredCookie{
			{Name: "__Secure-OSID", Value: "e2e-osid-123456", Domain: "flow.google.com", HostOnly: true, Path: "/", Secure: true, Expires: now.Add(24 * time.Hour).Unix()},
			{Name: "SID", Value: "e2e-sid-123456", Domain: ".google.com", Path: "/", Secure: true, Expires: now.Add(24 * time.Hour).Unix()},
		},
	}, now); err != nil {
		t.Fatalf("SaveSession: %v", err)
	}

	png4K := append([]byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n', 0, 0, 0, 13, 'I', 'H', 'D', 'R'}, []byte("app-e2e-4k-b64-bytes")...)
	png2K := append([]byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n', 0, 0, 0, 13, 'I', 'H', 'D', 'R'}, []byte("app-e2e-2k-url-bytes")...)
	projectUUID := uuid.NewString()
	mediaUUID := uuid.NewString()

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/image/") {
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(png2K)
			return
		}
		if r.Method == http.MethodGet {
			_, _ = fmt.Fprintf(w, `<html><script>window.WIZ_global_data={"cfb2h":"boq_labs-ai-sandbox-frontend_20260401.01_p0","FdrFJe":"123","SNlM0e":"at-e2e","oPEP7c":"e2e@example.com"};</script></html>`)
			return
		}
		if err := r.ParseForm(); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var env [][][]any
		if err := json.Unmarshal([]byte(r.Form.Get("f.req")), &env); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		rpcID, _ := env[0][0][0].(string)
		argStr, _ := env[0][0][1].(string)
		var arg []any
		_ = json.Unmarshal([]byte(argStr), &arg)

		writeFrame := func(payload any) {
			raw, _ := json.Marshal(payload)
			frames, _ := json.Marshal([][]any{{"wrb.fr", rpcID, string(raw), nil, nil, nil, "generic"}})
			_, _ = fmt.Fprintf(w, ")]}'\n\n%d\n%s\n", len(frames), string(frames))
		}
		switch rpcID {
		case "jHPbke":
			writeFrame([]any{projectUUID})
		case "ogiZ0b":
			writeFrame([]any{[]any{[]any{mediaUUID, srv.URL + "/image/1k-ignored.png"}}})
		case "SPrCad":
			resEnum, _ := arg[1].(float64)
			if resEnum == 2 {
				writeFrame([]any{mediaUUID, base64.StdEncoding.EncodeToString(png4K)})
				return
			}
			writeFrame([]any{mediaUUID, srv.URL + "/image/" + mediaUUID + "-2k.png"})
		default:
			http.Error(w, "unexpected rpc "+rpcID, http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	store := staging.NewMemoryAssetStore()
	adp, err := flow.New(ctx, flow.Config{
		BaseURL:     srv.URL,
		Vault:       v,
		AssetStore:  store,
		JournalPath: filepath.Join(t.TempDir(), "flow.db"),
		Accounts:    map[string]flow.AccountConfig{"flow-e2e": {Tier: domain.FlowTierUlt}},
		Captcha:     &appStubCaptcha{},
	})
	if err != nil {
		t.Fatalf("flow.New: %v", err)
	}
	defer func() { _ = adp.Close() }()

	persister := NewStagingPersister(store, func() string { return srv.URL }, srv.Client())

	for _, tc := range []struct {
		idem      string
		model     string
		wantBytes []byte
	}{
		{idem: "e2e-4k-b64", model: "gemini-3.1-flash-image-4k", wantBytes: png4K},
		{idem: "e2e-2k-url", model: "gemini-3.1-flash-image-2k", wantBytes: png2K},
	} {
		prep, err := adp.Prepare(ctx, "flow-e2e", domain.JobSpec{
			IdempotencyKey: tc.idem, Kind: domain.MediaImage, Model: tc.model, Prompt: "e2e upsample",
		})
		if err != nil {
			t.Fatalf("%s Prepare: %v", tc.idem, err)
		}
		rec, err := adp.Submit(ctx, prep)
		if err != nil {
			t.Fatalf("%s Submit: %v", tc.idem, err)
		}
		st, err := adp.Poll(ctx, rec)
		if err != nil || st.Phase != domain.PhaseSucceeded {
			t.Fatalf("%s Poll: st=%+v err=%v", tc.idem, st, err)
		}
		persisted, err := persister(ctx, domain.MediaImage, st.MediaURLs)
		if err != nil || len(persisted) != 1 {
			t.Fatalf("%s persister: urls=%v err=%v", tc.idem, persisted, err)
		}
		rewriteLocalAssetURLs(persisted, func() string { return srv.URL })
		parsed, err := url.Parse(persisted[0])
		if err != nil || !strings.HasPrefix(parsed.Path, "/v1/media/assets/") {
			t.Fatalf("%s unexpected persisted URL %q", tc.idem, persisted[0])
		}
		assetID := strings.TrimPrefix(parsed.Path, "/v1/media/assets/")
		loaded, err := store.Load(ctx, assetID)
		if err != nil || !bytes.Equal(loaded.Data, tc.wantBytes) {
			t.Fatalf("%s loaded bytes mismatch: err=%v len=%d", tc.idem, err, len(loaded.Data))
		}
	}
}

type appStubCaptcha struct{}

func (*appStubCaptcha) Solve(context.Context, flow.CaptchaRequest) (flow.CaptchaSolution, error) {
	return flow.CaptchaSolution{Token: "e2e-cap-tok"}, nil
}
