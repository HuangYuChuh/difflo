package flow

import (
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

const flowFixturesRelDir = "../../../docs/fixtures/flow"

var (
	forbiddenTerms = []string{"\u53cd\u4ee3", "\u7f51\u9875\u9006\u5411"}
	emailPattern   = regexp.MustCompile(`[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}`)
	googleKeyPat   = regexp.MustCompile(`AIza[0-9A-Za-z\-_]{20,}`)
	jwtPattern     = regexp.MustCompile(`eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}`)
)

func readFlowFixture(t *testing.T, name string) []byte {
	t.Helper()
	path := filepath.Join(flowFixturesRelDir, name)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read fixture %s: %v", path, err)
	}
	return raw
}

func TestFlowFixturesValidJSONAndSanitized(t *testing.T) {
	entries, err := os.ReadDir(flowFixturesRelDir)
	if err != nil {
		t.Fatalf("read fixtures directory %s: %v", flowFixturesRelDir, err)
	}

	jsonCount := 0
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		raw := readFlowFixture(t, name)
		text := string(raw)

		for _, term := range forbiddenTerms {
			if strings.Contains(text, term) {
				t.Errorf("fixture %s contains forbidden term %q", name, term)
			}
		}
		if googleKeyPat.MatchString(text) {
			t.Errorf("fixture %s appears to contain a real Google API key", name)
		}
		if jwtPattern.MatchString(text) {
			t.Errorf("fixture %s appears to contain a JWT token", name)
		}
		for _, email := range emailPattern.FindAllString(text, -1) {
			lower := strings.ToLower(email)
			if !strings.HasSuffix(lower, "@example.com") && !strings.HasSuffix(lower, "@example.org") {
				t.Errorf("fixture %s contains non-placeholder email %q", name, email)
			}
		}

		if strings.HasSuffix(name, ".json") {
			jsonCount++
			if !json.Valid(raw) {
				t.Errorf("fixture %s is not valid JSON", name)
			}
		}
	}

	if jsonCount < 6 {
		t.Fatalf("expected at least 6 Flow fixture JSON files, got %d", jsonCount)
	}
}

func TestFlowFixturesSessionAndProjectParse(t *testing.T) {
	var sessFixture struct {
		ProjectsBootstrap struct {
			Response struct {
				HTMLExcerpt string `json:"html_excerpt"`
			} `json:"response"`
			Expected struct {
				BL    string `json:"bl"`
				SID   string `json:"sid"`
				AT    string `json:"at"`
				Email string `json:"email"`
			} `json:"expected"`
		} `json:"projects_bootstrap"`
	}
	if err := json.Unmarshal(readFlowFixture(t, "session_rotate_and_projects.json"), &sessFixture); err != nil {
		t.Fatalf("decode session fixture: %v", err)
	}

	meta, err := parseBootstrapHTML(sessFixture.ProjectsBootstrap.Response.HTMLExcerpt)
	if err != nil {
		t.Fatalf("parseBootstrapHTML: %v", err)
	}
	if meta.bl != sessFixture.ProjectsBootstrap.Expected.BL ||
		meta.sid != sessFixture.ProjectsBootstrap.Expected.SID ||
		meta.at != sessFixture.ProjectsBootstrap.Expected.AT {
		t.Fatalf("bootstrap meta mismatch: got=%+v want=%+v", meta, sessFixture.ProjectsBootstrap.Expected)
	}
	if gotEmail := ExtractAccountEmail(sessFixture.ProjectsBootstrap.Response.HTMLExcerpt); gotEmail != sessFixture.ProjectsBootstrap.Expected.Email {
		t.Fatalf("ExtractAccountEmail = %q, want %q", gotEmail, sessFixture.ProjectsBootstrap.Expected.Email)
	}

	var projFixture struct {
		RPCID    string `json:"rpc_id"`
		Response struct {
			RawBatchExecute string `json:"raw_batchexecute"`
		} `json:"response"`
		Expected struct {
			ProjectID string `json:"project_id"`
		} `json:"expected"`
	}
	if err := json.Unmarshal(readFlowFixture(t, "project_create.json"), &projFixture); err != nil {
		t.Fatalf("decode project fixture: %v", err)
	}

	frames, err := parseBatchExecuteFrames([]byte(projFixture.Response.RawBatchExecute))
	if err != nil {
		t.Fatalf("parseBatchExecuteFrames(project): %v", err)
	}
	payload, err := extractBatchExecuteResult(projFixture.RPCID, frames)
	if err != nil {
		t.Fatalf("extractBatchExecuteResult(project): %v", err)
	}
	if gotID := findFirstUUID(payload, nil); gotID != projFixture.Expected.ProjectID {
		t.Fatalf("project UUID = %q, want %q", gotID, projFixture.Expected.ProjectID)
	}
}

func TestFlowFixturesImageAndVideoParse(t *testing.T) {
	var imgFixture struct {
		PlaceholderMediaBase string `json:"placeholder_media_base"`
		UploadImage          struct {
			RPCID            string `json:"rpc_id"`
			ResponseRawBatch string `json:"response_raw_batchexecute"`
			ExpectedMediaID  string `json:"expected_media_id"`
		} `json:"upload_image"`
		GenerateImage struct {
			RPCID              string   `json:"rpc_id"`
			ResponseRawBatch   string   `json:"response_raw_batchexecute"`
			ExpectedMediaIDs   []string `json:"expected_media_ids"`
			ExpectedInlinePath string   `json:"expected_inline_url_path"`
		} `json:"generate_image"`
		ResolveMedia struct {
			RPCID                string `json:"rpc_id"`
			ResponseRawBatch     string `json:"response_raw_batchexecute"`
			ExpectedResolvedPath string `json:"expected_resolved_url_path"`
		} `json:"resolve_media"`
	}
	if err := json.Unmarshal(readFlowFixture(t, "image_generate_and_upload.json"), &imgFixture); err != nil {
		t.Fatalf("decode image fixture: %v", err)
	}
	base := imgFixture.PlaceholderMediaBase

	uploadRaw := strings.ReplaceAll(imgFixture.UploadImage.ResponseRawBatch, "__MEDIA_BASE__", base)
	uploadFrames, err := parseBatchExecuteFrames([]byte(uploadRaw))
	if err != nil {
		t.Fatalf("parseBatchExecuteFrames(upload): %v", err)
	}
	uploadPayload, err := extractBatchExecuteResult(imgFixture.UploadImage.RPCID, uploadFrames)
	if err != nil {
		t.Fatalf("extractBatchExecuteResult(upload): %v", err)
	}
	if got := extractUploadedImageMediaID(uploadPayload, "11111111-1111-4111-8111-111111111111"); got != imgFixture.UploadImage.ExpectedMediaID {
		t.Fatalf("uploaded media ID = %q, want %q", got, imgFixture.UploadImage.ExpectedMediaID)
	}

	genRaw := strings.ReplaceAll(imgFixture.GenerateImage.ResponseRawBatch, "__MEDIA_BASE__", base)
	genFrames, err := parseBatchExecuteFrames([]byte(genRaw))
	if err != nil {
		t.Fatalf("parseBatchExecuteFrames(image gen): %v", err)
	}
	genPayload, err := extractBatchExecuteResult(imgFixture.GenerateImage.RPCID, genFrames)
	if err != nil {
		t.Fatalf("extractBatchExecuteResult(image gen): %v", err)
	}
	pairs := extractGeneratedMediaPairs(genPayload, nil)
	if len(pairs) != len(imgFixture.GenerateImage.ExpectedMediaIDs) {
		t.Fatalf("got %d media pairs, want %d: %+v", len(pairs), len(imgFixture.GenerateImage.ExpectedMediaIDs), pairs)
	}
	if pairs[0].mediaID != imgFixture.GenerateImage.ExpectedMediaIDs[0] ||
		pairs[0].imageURL != base+imgFixture.GenerateImage.ExpectedInlinePath {
		t.Fatalf("unexpected first media pair: %+v", pairs[0])
	}
	if pairs[1].mediaID != imgFixture.GenerateImage.ExpectedMediaIDs[1] || pairs[1].imageURL != "" {
		t.Fatalf("unexpected second media pair: %+v", pairs[1])
	}

	resolveRaw := strings.ReplaceAll(imgFixture.ResolveMedia.ResponseRawBatch, "__MEDIA_BASE__", base)
	resolveFrames, err := parseBatchExecuteFrames([]byte(resolveRaw))
	if err != nil {
		t.Fatalf("parseBatchExecuteFrames(resolve): %v", err)
	}
	resolvePayload, err := extractBatchExecuteResult(imgFixture.ResolveMedia.RPCID, resolveFrames)
	if err != nil {
		t.Fatalf("extractBatchExecuteResult(resolve): %v", err)
	}
	if got := pickResolvedImageURL(resolvePayload, pairs[1].mediaID, nil); got != base+imgFixture.ResolveMedia.ExpectedResolvedPath {
		t.Fatalf("resolved image URL = %q, want %q", got, base+imgFixture.ResolveMedia.ExpectedResolvedPath)
	}

	var vidFixture struct {
		ProjectID            string `json:"project_id"`
		PlaceholderMediaBase string `json:"placeholder_media_base"`
		UploadVideoFinalize  struct {
			Response        json.RawMessage `json:"response"`
			ExpectedMediaID string          `json:"expected_media_id"`
		} `json:"upload_video_finalize"`
		SubmitResponse struct {
			RawBatchExecute     string `json:"raw_batchexecute"`
			ExpectedOperationID string `json:"expected_operation_id"`
			ExpectedMediaName   string `json:"expected_media_name"`
		} `json:"submit_response"`
		PollStatusProcessing struct {
			RPCID           string `json:"rpc_id"`
			RawBatchExecute string `json:"raw_batchexecute"`
		} `json:"poll_status_processing"`
		PollStatusCompleted struct {
			RPCID                string `json:"rpc_id"`
			RawBatchExecute      string `json:"raw_batchexecute"`
			ExpectedVideoURLPath string `json:"expected_video_url_path"`
		} `json:"poll_status_completed"`
	}
	if err := json.Unmarshal(readFlowFixture(t, "video_generate.json"), &vidFixture); err != nil {
		t.Fatalf("decode video fixture: %v", err)
	}

	fin, err := parseVideoUploadFinalizeResponse(vidFixture.UploadVideoFinalize.Response)
	if err != nil {
		t.Fatalf("parseVideoUploadFinalizeResponse: %v", err)
	}
	if fin.MediaID != vidFixture.UploadVideoFinalize.ExpectedMediaID {
		t.Fatalf("video upload finalize mediaId = %q, want %q", fin.MediaID, vidFixture.UploadVideoFinalize.ExpectedMediaID)
	}

	subFrames, err := parseBatchExecuteFrames([]byte(vidFixture.SubmitResponse.RawBatchExecute))
	if err != nil {
		t.Fatalf("parseBatchExecuteFrames(video submit): %v", err)
	}
	subPayload, err := extractBatchExecuteResult(rpcGenerateVideoStart, subFrames)
	if err != nil {
		t.Fatalf("extractBatchExecuteResult(video submit): %v", err)
	}
	sub, err := parseVideoSubmissionPayload(subPayload, vidFixture.ProjectID)
	if err != nil {
		t.Fatalf("parseVideoSubmissionPayload: %v", err)
	}
	if len(sub.Operations) != 1 ||
		sub.Operations[0].OperationID != vidFixture.SubmitResponse.ExpectedOperationID ||
		sub.Operations[0].MediaName != vidFixture.SubmitResponse.ExpectedMediaName {
		t.Fatalf("unexpected video operations: %+v", sub.Operations)
	}

	procFrames, err := parseBatchExecuteFrames([]byte(vidFixture.PollStatusProcessing.RawBatchExecute))
	if err != nil {
		t.Fatalf("parseBatchExecuteFrames(video processing): %v", err)
	}
	procPayload, err := extractBatchExecuteResult(vidFixture.PollStatusProcessing.RPCID, procFrames)
	if err != nil {
		t.Fatalf("extractBatchExecuteResult(video processing): %v", err)
	}
	if procObs := parseVideoStatusPayload(procPayload, sub.Operations); procObs.Completed || procObs.FailureCode != "" {
		t.Fatalf("expected in-progress video poll observation, got %+v", procObs)
	}

	pollRaw := strings.ReplaceAll(vidFixture.PollStatusCompleted.RawBatchExecute, "__MEDIA_BASE__", vidFixture.PlaceholderMediaBase)
	pollFrames, err := parseBatchExecuteFrames([]byte(pollRaw))
	if err != nil {
		t.Fatalf("parseBatchExecuteFrames(video poll): %v", err)
	}
	pollPayload, err := extractBatchExecuteResult(vidFixture.PollStatusCompleted.RPCID, pollFrames)
	if err != nil {
		t.Fatalf("extractBatchExecuteResult(video poll): %v", err)
	}
	obs := parseVideoStatusPayload(pollPayload, sub.Operations)
	wantVideoURL := vidFixture.PlaceholderMediaBase + vidFixture.PollStatusCompleted.ExpectedVideoURLPath
	if !obs.Completed || len(obs.VideoURLs) != 1 || obs.VideoURLs[0] != wantVideoURL {
		t.Fatalf("unexpected video poll observation: %+v (want %q)", obs, wantVideoURL)
	}
}

func TestFlowFixturesQuotaTiersAndCaptchaParse(t *testing.T) {
	var quotaFixture struct {
		RPCID   string `json:"rpc_id"`
		Samples []struct {
			Name            string  `json:"name"`
			ExpectedTier    string  `json:"expected_tier"`
			ExpectedCredits float64 `json:"expected_credits"`
			RawBatchExecute string  `json:"raw_batchexecute"`
		} `json:"samples"`
	}
	if err := json.Unmarshal(readFlowFixture(t, "quota_and_tiers.json"), &quotaFixture); err != nil {
		t.Fatalf("decode quota fixture: %v", err)
	}
	if len(quotaFixture.Samples) != 4 {
		t.Fatalf("expected 4 tier samples, got %d", len(quotaFixture.Samples))
	}
	for _, sample := range quotaFixture.Samples {
		frames, err := parseBatchExecuteFrames([]byte(sample.RawBatchExecute))
		if err != nil {
			t.Fatalf("%s: parseBatchExecuteFrames: %v", sample.Name, err)
		}
		payload, err := extractBatchExecuteResult(quotaFixture.RPCID, frames)
		if err != nil {
			t.Fatalf("%s: extractBatchExecuteResult: %v", sample.Name, err)
		}
		info, err := parseFlowCreditsPayload(payload)
		if err != nil {
			t.Fatalf("%s: parseFlowCreditsPayload: %v", sample.Name, err)
		}
		wantTier, ok := domain.ParseFlowTier(sample.ExpectedTier)
		if !ok {
			t.Fatalf("%s: invalid expected tier %q", sample.Name, sample.ExpectedTier)
		}
		if info.Tier != wantTier || info.Credits != sample.ExpectedCredits {
			t.Fatalf("%s: got tier=%s credits=%.0f, want tier=%s credits=%.0f", sample.Name, info.Tier, info.Credits, wantTier, sample.ExpectedCredits)
		}
	}

	var capFixture struct {
		Providers map[string]json.RawMessage `json:"providers"`
	}
	if err := json.Unmarshal(readFlowFixture(t, "captcha_providers.json"), &capFixture); err != nil {
		t.Fatalf("decode captcha fixture: %v", err)
	}
	for _, name := range []string{"yescaptcha", "capsolver", "captcha.run", "2captcha"} {
		raw, ok := capFixture.Providers[name]
		if !ok {
			t.Fatalf("missing captcha provider fixture %q", name)
		}
		if _, err := NormalizeCaptchaProvider(name); err != nil {
			t.Fatalf("NormalizeCaptchaProvider(%q): %v", name, err)
		}
		if name == "captcha.run" {
			var cr struct {
				CreateTask struct {
					Response json.RawMessage `json:"response"`
				} `json:"create_task"`
				GetTaskResult struct {
					ResponseReady json.RawMessage `json:"response_ready"`
				} `json:"get_task_result"`
			}
			if err := json.Unmarshal(raw, &cr); err != nil {
				t.Fatalf("decode captcha.run fixture: %v", err)
			}
			var createEnv, pollEnv captchaRunEnvelope
			if err := json.Unmarshal(cr.CreateTask.Response, &createEnv); err != nil {
				t.Fatalf("decode captcha.run create: %v", err)
			}
			if err := json.Unmarshal(cr.GetTaskResult.ResponseReady, &pollEnv); err != nil {
				t.Fatalf("decode captcha.run poll: %v", err)
			}
			if gotID := extractCaptchaRunTaskID(createEnv); gotID == "" {
				t.Fatalf("captcha.run create taskId empty")
			}
			if tok, _ := extractCaptchaRunSolution(pollEnv); tok != "REDACTED_TOKEN" {
				t.Fatalf("captcha.run solution token = %q, want REDACTED_TOKEN", tok)
			}
			continue
		}
		if name == "2captcha" {
			var tc struct {
				CreateTaskV2 struct {
					Response standardCaptchaCreateResponse `json:"response"`
				} `json:"create_task_v2"`
				GetTaskResultV2 struct {
					ResponseReady standardCaptchaResultResponse `json:"response_ready"`
				} `json:"get_task_result_v2"`
				LegacyV1 struct {
					CreateResponse json.RawMessage `json:"create_response"`
					PollPending    json.RawMessage `json:"poll_pending"`
					PollReady      json.RawMessage `json:"poll_ready"`
				} `json:"legacy_v1"`
			}
			if err := json.Unmarshal(raw, &tc); err != nil {
				t.Fatalf("decode 2captcha fixture: %v", err)
			}
			if _, _, ok := parseCaptchaTaskID(tc.CreateTaskV2.Response.TaskID); !ok {
				t.Fatalf("2captcha v2 create taskId failed to parse")
			}
			if tc.GetTaskResultV2.ResponseReady.Status != "ready" || tc.GetTaskResultV2.ResponseReady.Solution.GRecaptchaResponse != "REDACTED_TOKEN" {
				t.Fatalf("2captcha v2 poll ready mismatch: %+v", tc.GetTaskResultV2.ResponseReady)
			}
			if st, id, _, _, err := parseTwoCaptchaLegacyPayload(tc.LegacyV1.CreateResponse); err != nil || st != 1 || id == "" {
				t.Fatalf("2captcha legacy create parse failed: status=%d id=%q err=%v", st, id, err)
			}
			if st, code, _, _, err := parseTwoCaptchaLegacyPayload(tc.LegacyV1.PollPending); err != nil || st != 0 || code != "CAPCHA_NOT_READY" {
				t.Fatalf("2captcha legacy pending parse failed: status=%d code=%q err=%v", st, code, err)
			}
			if st, tok, _, _, err := parseTwoCaptchaLegacyPayload(tc.LegacyV1.PollReady); err != nil || st != 1 || tok != "REDACTED_TOKEN" {
				t.Fatalf("2captcha legacy ready parse failed: status=%d tok=%q err=%v", st, tok, err)
			}
			continue
		}
		var std struct {
			CreateTask struct {
				Response standardCaptchaCreateResponse `json:"response"`
			} `json:"create_task"`
			GetTaskResult struct {
				ResponseReady standardCaptchaResultResponse `json:"response_ready"`
			} `json:"get_task_result"`
		}
		if err := json.Unmarshal(raw, &std); err != nil {
			t.Fatalf("decode %s fixture: %v", name, err)
		}
		if _, _, ok := parseCaptchaTaskID(std.CreateTask.Response.TaskID); !ok {
			t.Fatalf("%s create taskId failed to parse", name)
		}
		if std.GetTaskResult.ResponseReady.Status != "ready" || std.GetTaskResult.ResponseReady.Solution.GRecaptchaResponse != "REDACTED_TOKEN" {
			t.Fatalf("%s poll ready response mismatch: %+v", name, std.GetTaskResult.ResponseReady)
		}
	}
}

func TestFlowFixturesUpsampleParse(t *testing.T) {
	var fixture struct {
		PlaceholderMediaBase string `json:"placeholder_media_base"`
		Upsample2K4K         struct {
			RPCID                      string `json:"rpc_id"`
			ResponseURLRawBatch        string `json:"response_url_raw_batchexecute"`
			ExpectedURLPath            string `json:"expected_url_path"`
			ResponseBase64RawBatch     string `json:"response_base64_raw_batchexecute"`
			ExpectedBase64Mime         string `json:"expected_base64_mime"`
		} `json:"upsample_2k_4k"`
		Upsample8K struct {
			RPCID                    string `json:"rpc_id"`
			ResponseAsyncRawBatch    string `json:"response_async_raw_batchexecute"`
			ExpectedAsyncMediaID     string `json:"expected_async_media_id"`
			PollAs29sRawBatch        string `json:"poll_as29s_raw_batchexecute"`
			ExpectedResolvedURLPath  string `json:"expected_resolved_url_path"`
		} `json:"upsample_8k"`
	}
	if err := json.Unmarshal(readFlowFixture(t, "image_generate_and_upload.json"), &fixture); err != nil {
		t.Fatalf("decode upsample fixture: %v", err)
	}
	base := fixture.PlaceholderMediaBase

	// SPrCad URL response
	urlRaw := strings.ReplaceAll(fixture.Upsample2K4K.ResponseURLRawBatch, "__MEDIA_BASE__", base)
	urlFrames, err := parseBatchExecuteFrames([]byte(urlRaw))
	if err != nil {
		t.Fatalf("parseBatchExecuteFrames(SPrCad url): %v", err)
	}
	urlPayload, err := extractBatchExecuteResult(fixture.Upsample2K4K.RPCID, urlFrames)
	if err != nil {
		t.Fatalf("extractBatchExecuteResult(SPrCad url): %v", err)
	}
	if got := pickResolvedImageURL(urlPayload, "55555555-5555-4555-8555-555555555555", nil); got != base+fixture.Upsample2K4K.ExpectedURLPath {
		t.Fatalf("SPrCad URL = %q, want %q", got, base+fixture.Upsample2K4K.ExpectedURLPath)
	}

	// SPrCad Base64 response
	b64Frames, err := parseBatchExecuteFrames([]byte(fixture.Upsample2K4K.ResponseBase64RawBatch))
	if err != nil {
		t.Fatalf("parseBatchExecuteFrames(SPrCad base64): %v", err)
	}
	b64Payload, err := extractBatchExecuteResult(fixture.Upsample2K4K.RPCID, b64Frames)
	if err != nil {
		t.Fatalf("extractBatchExecuteResult(SPrCad base64): %v", err)
	}
	decoded, mimeType, ok := extractBase64Image(b64Payload)
	if !ok || len(decoded) == 0 || mimeType != fixture.Upsample2K4K.ExpectedBase64Mime {
		t.Fatalf("SPrCad base64 decode unexpected: ok=%v len=%d mime=%q wantMime=%q", ok, len(decoded), mimeType, fixture.Upsample2K4K.ExpectedBase64Mime)
	}

	// LcEY2c async UUID + as29s resolution
	asyncFrames, err := parseBatchExecuteFrames([]byte(fixture.Upsample8K.ResponseAsyncRawBatch))
	if err != nil {
		t.Fatalf("parseBatchExecuteFrames(LcEY2c async): %v", err)
	}
	asyncPayload, err := extractBatchExecuteResult(fixture.Upsample8K.RPCID, asyncFrames)
	if err != nil {
		t.Fatalf("extractBatchExecuteResult(LcEY2c async): %v", err)
	}
	if gotUUID := findFirstUUID(asyncPayload, nil); gotUUID != fixture.Upsample8K.ExpectedAsyncMediaID {
		t.Fatalf("LcEY2c async UUID = %q, want %q", gotUUID, fixture.Upsample8K.ExpectedAsyncMediaID)
	}
	pollRaw := strings.ReplaceAll(fixture.Upsample8K.PollAs29sRawBatch, "__MEDIA_BASE__", base)
	pollFrames, err := parseBatchExecuteFrames([]byte(pollRaw))
	if err != nil {
		t.Fatalf("parseBatchExecuteFrames(as29s 8k): %v", err)
	}
	pollPayload, err := extractBatchExecuteResult(rpcResolveMedia, pollFrames)
	if err != nil {
		t.Fatalf("extractBatchExecuteResult(as29s 8k): %v", err)
	}
	if got := pickResolvedImageURL(pollPayload, fixture.Upsample8K.ExpectedAsyncMediaID, nil); got != base+fixture.Upsample8K.ExpectedResolvedURLPath {
		t.Fatalf("as29s 8k resolved URL = %q, want %q", got, base+fixture.Upsample8K.ExpectedResolvedURLPath)
	}
}
