package e2e

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter/flow"
	"github.com/HuangYuChuh/difflo/internal/app"
	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/staging"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

const (
	liveFlowImagePrompt = "a minimal studio photograph of a ceramic teacup on a wooden table, soft daylight"
	liveFlowVideoPrompt = "gentle morning sunlight moving across a calm wooden desk with a ceramic teacup"
	minLiveSecretLen    = 6
)

var webmEBMLMagic = []byte{0x1a, 0x45, 0xdf, 0xa3}

func TestLiveFlowSmoke(t *testing.T) {
	if strings.TrimSpace(os.Getenv("DIFFLO_LIVE_FLOW")) != "1" {
		t.Skip("set DIFFLO_LIVE_FLOW=1 to run live Google Flow image and video verification")
	}
	t.Setenv(config.MasterKeyEnvVar, "")

	rawCookies := loadRequiredFlowCookies(t)
	captchaProviderRaw := strings.TrimSpace(os.Getenv("DIFFLO_FLOW_CAPTCHA_PROVIDER"))
	if captchaProviderRaw == "" {
		captchaProviderRaw = flow.DefaultCaptchaProvider
	}
	captchaProvider, err := flow.NormalizeCaptchaProvider(captchaProviderRaw)
	if err != nil {
		t.Fatalf("invalid DIFFLO_FLOW_CAPTCHA_PROVIDER: %v", err)
	}
	captchaKey := strings.TrimSpace(os.Getenv("DIFFLO_FLOW_CAPTCHA_KEY"))
	if captchaKey == "" {
		t.Fatal("missing required DIFFLO_FLOW_CAPTCHA_KEY when DIFFLO_LIVE_FLOW=1")
	}

	proxyURL := strings.TrimSpace(os.Getenv("DIFFLO_FLOW_PROXY"))
	endpoint := strings.TrimSpace(os.Getenv("DIFFLO_FLOW_ENDPOINT"))
	captchaBaseURL := strings.TrimSpace(os.Getenv("DIFFLO_FLOW_CAPTCHA_BASE_URL"))
	captchaTaskType := strings.TrimSpace(os.Getenv("DIFFLO_FLOW_CAPTCHA_TASK_TYPE"))
	secrets := collectLiveFlowSecrets(rawCookies, captchaKey, proxyURL, endpoint, captchaBaseURL, nil)

	imageModel := strings.TrimSpace(os.Getenv("DIFFLO_FLOW_IMAGE_MODEL"))
	if imageModel == "" {
		imageModel = flow.DefaultImageModel
	}
	videoModel := strings.TrimSpace(os.Getenv("DIFFLO_FLOW_VIDEO_MODEL"))
	if videoModel == "" {
		videoModel = "veo-3.1-lite"
	}

	var videoDurationSec int
	if rawDur := strings.TrimSpace(os.Getenv("DIFFLO_FLOW_VIDEO_DURATION_SEC")); rawDur != "" {
		parsed, convErr := strconv.Atoi(rawDur)
		if convErr != nil || parsed <= 0 {
			t.Fatalf("invalid DIFFLO_FLOW_VIDEO_DURATION_SEC %q: must be a positive integer", rawDur)
		}
		videoDurationSec = parsed
	}

	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
	defer cancel()

	httpClient, err := flow.NewHTTPClient(flow.DefaultValidationTimeout, proxyURL, false)
	if err != nil {
		t.Fatalf("initialize Flow HTTP client: %s", redactLiveFlowSecrets(err.Error(), secrets))
	}
	validator := &flow.Validator{
		BaseURL:    endpoint,
		HTTPClient: httpClient,
	}
	validated, err := validator.ValidateSession(ctx, rawCookies)
	if err != nil {
		t.Fatalf("Flow session validation failed: %s", redactLiveFlowSecrets(err.Error(), secrets))
	}
	secrets = collectLiveFlowSecrets(rawCookies, captchaKey, proxyURL, endpoint, captchaBaseURL, validated.Cookies)

	vaultKey, err := flow.SessionVaultKey(validated.Email)
	if err != nil {
		t.Fatalf("derive Flow session vault key: %v", err)
	}

	workDir := t.TempDir()
	dataDir := filepath.Join(workDir, "difflo-live-flow-data")
	const accountID = "flow-live-1"
	const captchaVaultKey = "flow/captcha/live-key"

	rawCfg := map[string]any{
		"data_dir":    dataDir,
		"listen_addr": "127.0.0.1:0",
		"providers": map[string]any{
			"flow": map[string]any{
				"enabled":  true,
				"channel":  string(domain.ChannelWebSession),
				"endpoint": endpoint,
				"captcha": map[string]any{
					"provider":  captchaProvider,
					"base_url":  captchaBaseURL,
					"vault_key": captchaVaultKey,
					"task_type": captchaTaskType,
				},
				"accounts": []map[string]any{{
					"id":              accountID,
					"alias":           "Host Live Flow",
					"enabled":         true,
					"priority":        1,
					"max_concurrency": 1,
					"vault_key":       vaultKey,
					"proxy_url":       proxyURL,
					"buckets": []map[string]any{{
						"kind":        "monthly_sub",
						"remaining":   0,
						"known_exact": false,
					}},
				}},
			},
		},
	}
	cfgBytes, err := json.MarshalIndent(rawCfg, "", "  ")
	if err != nil {
		t.Fatalf("marshal live Flow config: %v", err)
	}
	cfgPath := filepath.Join(workDir, "difflo-live-flow.json")
	if err := os.WriteFile(cfgPath, cfgBytes, 0o600); err != nil {
		t.Fatalf("write live Flow config: %v", err)
	}

	loadedCfg, err := config.Load(cfgPath)
	if err != nil {
		t.Fatalf("config.Load: %s", redactLiveFlowSecrets(err.Error(), secrets))
	}
	rt, err := app.BuildFromConfig(ctx, loadedCfg, app.BuildOptions{Version: "0.2.0-live-flow"})
	if err != nil {
		t.Fatalf("app.BuildFromConfig: %s", redactLiveFlowSecrets(err.Error(), secrets))
	}
	registerRuntimeCleanup(t, rt)

	if _, _, err := flow.SaveSession(rt.Vault, flow.SessionRecord{
		Email:     validated.Email,
		AccountID: accountID,
		Cookies:   validated.Cookies,
	}, time.Now().UTC()); err != nil {
		t.Fatalf("save validated Flow session: %s", redactLiveFlowSecrets(err.Error(), secrets))
	}
	if err := rt.Vault.Set(captchaVaultKey, vault.NewSecretString(captchaKey)); err != nil {
		t.Fatalf("save Flow captcha key: %s", redactLiveFlowSecrets(err.Error(), secrets))
	}

	netHarness := newTestNetwork(t, 5*time.Minute)
	baseURL := netHarness.startRuntimeServer(ctx, t, rt)

	beforeReport, err := rt.Quota(ctx, true)
	if err != nil {
		t.Fatalf("initial rt.Quota(syncLive=true): %s", redactLiveFlowSecrets(err.Error(), secrets))
	}
	assertSyncedQuotaResult(t, beforeReport, accountID)

	outDir := strings.TrimSpace(os.Getenv("DIFFLO_FLOW_OUTPUT_DIR"))
	if outDir == "" {
		outDir = filepath.Join(workDir, "live-flow-output")
	}
	if err := os.MkdirAll(outDir, 0o700); err != nil {
		t.Fatalf("create live Flow output dir: %v", err)
	}

	imgCreated := submitRESTImageJob(ctx, t, netHarness.client, baseURL, map[string]any{
		"idempotency_key": fmt.Sprintf("live-flow-image-%d", time.Now().UnixNano()),
		"kind":            "image",
		"model":           imageModel,
		"prompt":          liveFlowImagePrompt,
		"aspect_ratio":    "1:1",
		"resolution":      "1k",
	})
	imgJob := pollJobUntilSucceeded(ctx, t, netHarness.client, baseURL, imgCreated.JobID, 2*time.Second)
	if len(imgJob.MediaURLs) == 0 {
		t.Fatalf("live Flow image job %s succeeded without media_urls", imgJob.JobID)
	}
	verifyPersistedAsset(ctx, t, rt.AssetStore, imgJob.MediaURLs[0])

	imgBytes := downloadBytes(ctx, t, netHarness.client, imgJob.MediaURLs[0])
	imgFormat, width, height, vErr := validateAnyImageBytes(imgBytes)
	if vErr != nil {
		t.Fatalf("downloaded live Flow image is invalid: %v", vErr)
	}
	imgPath := filepath.Join(outDir, fmt.Sprintf("%s_0.%s", imgJob.JobID, imgFormat))
	if wErr := os.WriteFile(imgPath, imgBytes, 0o600); wErr != nil {
		t.Fatalf("persist live Flow image: %v", wErr)
	}

	videoPayload := map[string]any{
		"idempotency_key": fmt.Sprintf("live-flow-video-%d", time.Now().UnixNano()),
		"kind":            "video",
		"model":           videoModel,
		"prompt":          liveFlowVideoPrompt,
		"aspect_ratio":    "16:9",
		"resolution":      "720p",
	}
	if videoDurationSec > 0 {
		videoPayload["duration_sec"] = videoDurationSec
	}
	vidCreated := submitRESTImageJob(ctx, t, netHarness.client, baseURL, videoPayload)
	vidJob := pollJobUntilSucceeded(ctx, t, netHarness.client, baseURL, vidCreated.JobID, 5*time.Second)
	if len(vidJob.MediaURLs) == 0 {
		t.Fatalf("live Flow video job %s succeeded without media_urls", vidJob.JobID)
	}
	verifyPersistedAsset(ctx, t, rt.AssetStore, vidJob.MediaURLs[0])

	vidBytes := downloadBytes(ctx, t, netHarness.client, vidJob.MediaURLs[0])
	vidExt, vidErr := validateLiveVideoBytes(vidBytes)
	if vidErr != nil {
		t.Fatalf("downloaded live Flow video is invalid: %v", vidErr)
	}
	vidPath := filepath.Join(outDir, fmt.Sprintf("%s_0.%s", vidJob.JobID, vidExt))
	if wErr := os.WriteFile(vidPath, vidBytes, 0o600); wErr != nil {
		t.Fatalf("persist live Flow video: %v", wErr)
	}

	t.Logf("live Flow smoke passed: account_id=%s image_job=%s (%s %dx%d %d bytes) video_job=%s (%s %d bytes)",
		accountID, imgJob.JobID, imgFormat, width, height, len(imgBytes), vidJob.JobID, vidExt, len(vidBytes))
}

func TestLiveFlowHelpersOffline(t *testing.T) {
	mp4Sample := []byte{0x00, 0x00, 0x00, 0x18, 'f', 't', 'y', 'p', 'i', 's', 'o', 'm', 0, 0, 2, 0}
	if ext, err := validateLiveVideoBytes(mp4Sample); err != nil || ext != "mp4" {
		t.Fatalf("expected valid mp4, got ext=%q err=%v", ext, err)
	}
	webmSample := append(slices.Clone(webmEBMLMagic), 0x9f, 0x42, 0x86, 0x81, 0x01, 0x42, 0xf7, 0x81)
	if ext, err := validateLiveVideoBytes(webmSample); err != nil || ext != "webm" {
		t.Fatalf("expected valid webm, got ext=%q err=%v", ext, err)
	}
	if _, err := validateLiveVideoBytes([]byte("<html>error</html>")); err == nil {
		t.Fatal("expected HTML payload to be rejected as invalid video")
	}

	rawCookie := "__Secure-1PSID=CookieSecretValue12345; SID=AnotherSecretValue67890"
	capKey := "CapKeySecret998877"
	proxy := (&url.URL{
		Scheme: "socks5",
		User:   url.UserPassword("proxyUser1", "proxyPassSecret2"),
		Host:   "localhost:1080",
	}).String()
	secrets := collectLiveFlowSecrets(rawCookie, capKey, proxy, "", "", nil)
	leaked := fmt.Sprintf("err cookie=%s sid=AnotherSecretValue67890 key=%s pass=proxyPassSecret2", "CookieSecretValue12345", capKey)
	redacted := redactLiveFlowSecrets(leaked, secrets)
	for _, needle := range []string{"CookieSecretValue12345", "AnotherSecretValue67890", capKey, "proxyPassSecret2"} {
		if strings.Contains(redacted, needle) {
			t.Fatalf("redacted output leaked %q: %s", needle, redacted)
		}
	}
}

func loadRequiredFlowCookies(t *testing.T) string {
	t.Helper()
	if raw := strings.TrimSpace(os.Getenv("DIFFLO_FLOW_COOKIES")); raw != "" {
		return raw
	}
	cookieFile := strings.TrimSpace(os.Getenv("DIFFLO_FLOW_COOKIE_FILE"))
	if cookieFile == "" {
		t.Fatal("missing required DIFFLO_FLOW_COOKIES or DIFFLO_FLOW_COOKIE_FILE when DIFFLO_LIVE_FLOW=1")
	}
	data, err := os.ReadFile(cookieFile)
	if err != nil {
		t.Fatalf("read DIFFLO_FLOW_COOKIE_FILE: %v", err)
	}
	raw := strings.TrimSpace(string(data))
	clear(data)
	if raw == "" {
		t.Fatal("DIFFLO_FLOW_COOKIE_FILE is empty")
	}
	return raw
}

func verifyPersistedAsset(ctx context.Context, t *testing.T, store staging.AssetStore, mediaURL string) {
	t.Helper()
	if store == nil {
		t.Fatal("runtime AssetStore is nil")
	}
	parsed, err := url.Parse(mediaURL)
	if err != nil {
		t.Fatalf("parse persisted media URL: %v", err)
	}
	const prefix = "/v1/media/assets/"
	idx := strings.Index(parsed.Path, prefix)
	if idx < 0 {
		t.Fatalf("expected persisted local staging URL containing %q, got path %q", prefix, parsed.Path)
	}
	assetID := path.Base(parsed.Path[idx+len(prefix):])
	meta, err := store.Stat(ctx, assetID)
	if err != nil {
		t.Fatalf("stat persisted asset %s in staging store: %v", assetID, err)
	}
	if meta.SizeBytes <= 0 {
		t.Fatalf("persisted asset %s has non-positive size %d", assetID, meta.SizeBytes)
	}
}

func validateLiveVideoBytes(data []byte) (string, error) {
	if len(data) < 12 {
		return "", fmt.Errorf("video payload too short (%d bytes)", len(data))
	}
	if bytes.Equal(data[4:8], []byte("ftyp")) {
		return "mp4", nil
	}
	if bytes.HasPrefix(data, webmEBMLMagic) {
		return "webm", nil
	}
	return "", fmt.Errorf("unrecognized video container header (%x)", data[:min(len(data), 12)])
}

func collectLiveFlowSecrets(rawCookies, captchaKey, proxyURL, endpoint, captchaBaseURL string, validated []flow.StoredCookie) []string {
	var secrets []string
	add := func(s string) {
		trimmed := strings.TrimSpace(s)
		if len(trimmed) >= minLiveSecretLen {
			secrets = append(secrets, trimmed)
		}
	}
	add(rawCookies)
	add(captchaKey)

	addCookies := func(list []flow.StoredCookie) {
		for _, c := range list {
			if c.Name != "" && c.Value != "" {
				add(c.Name + "=" + c.Value)
			}
			add(c.Value)
		}
	}
	if parsed, err := flow.ParseCookies(rawCookies); err == nil {
		addCookies(parsed)
	}
	addCookies(validated)

	for _, rawURL := range []string{proxyURL, endpoint, captchaBaseURL} {
		add(rawURL)
		parsed, err := url.Parse(strings.TrimSpace(rawURL))
		if err != nil || parsed.User == nil {
			continue
		}
		user := parsed.User.Username()
		pass, hasPass := parsed.User.Password()
		add(parsed.User.String())
		if len(user) >= 3 {
			secrets = append(secrets, user)
		}
		if hasPass && len(pass) >= 3 {
			secrets = append(secrets, pass)
		}
		if user != "" || hasPass {
			if enc := base64.StdEncoding.EncodeToString([]byte(user + ":" + pass)); len(enc) >= 4 {
				secrets = append(secrets, enc)
			}
		}
	}
	slices.SortFunc(secrets, func(a, b string) int {
		return len(b) - len(a)
	})
	return secrets
}

func redactLiveFlowSecrets(msg string, secrets []string) string {
	out := msg
	for _, secret := range secrets {
		if secret != "" {
			out = strings.ReplaceAll(out, secret, vault.RedactedPlaceholder)
		}
	}
	return vault.Redact(out)
}
