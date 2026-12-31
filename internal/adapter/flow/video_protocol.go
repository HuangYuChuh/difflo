package flow

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/url"
	"regexp"
	"strings"

	"github.com/google/uuid"

	"github.com/HuangYuChuh/difflo/internal/staging"
)

const (
	rpcUploadImage             = "maseQ"
	rpcGenerateVideoText       = "YhhmEf"
	rpcGenerateVideoStart      = "eb1hJf"
	rpcGenerateVideoStartEnd   = "nprQif"
	rpcGenerateVideoReferences = "MZZa6b"
	rpcExtendVideo             = "fZytfe"
	rpcCheckVideoStatus        = "jwpduf"

	UploadImageAction     = "UPLOAD_IMAGE"
	VideoGenerationAction = "VIDEO_GENERATION"

	flowVideoUploadPathPrefix = "/upload/v1/flow/upload/video/"
	flowMediaStatusProcessing = 1
	flowMediaStatusReady      = 3
)

var imageURLUUIDPattern = regexp.MustCompile(`(?i)/image/([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})`)

func buildProjectContext(projectID, recaptchaToken string) []any {
	return []any{
		nil, 22, nil, nil, nil, projectID, nil, nil, nil, nil,
		[]any{recaptchaToken, 1},
	}
}

func buildUploadImageArgument(projectID, recaptchaToken, mimeType, filename string, imageBytes []byte) []any {
	ext := "jpg"
	switch mimeType {
	case staging.MimePNG:
		ext = "png"
	case staging.MimeWebP:
		ext = "webp"
	}
	cleanName := strings.TrimSpace(filename)
	if cleanName == "" {
		cleanName = fmt.Sprintf("difflo_%s.%s", strings.ReplaceAll(uuid.NewString(), "-", "")[:12], ext)
	}
	return []any{
		buildProjectContext(projectID, recaptchaToken),
		base64.StdEncoding.EncodeToString(imageBytes),
		mimeType,
		1,
		nil,
		nil,
		nil,
		nil,
		cleanName,
		nil,
		strings.ToUpper(uuid.NewString()),
		strings.ToUpper(uuid.NewString()),
	}
}

func extractUploadedImageMediaID(payload any, projectID string) string {
	for _, imgURL := range collectImageURLs(payload) {
		if m := imageURLUUIDPattern.FindStringSubmatch(imgURL); len(m) == 2 {
			if !strings.EqualFold(m[1], projectID) {
				return m[1]
			}
		}
	}
	excluded := map[string]struct{}{
		strings.ToLower(strings.TrimSpace(projectID)): {},
	}
	return findFirstUUID(payload, excluded)
}

type parsedVideoUploadFinalize struct {
	MediaID string
	Status  string
}

func parseVideoUploadFinalizeResponse(raw []byte) (parsedVideoUploadFinalize, error) {
	var body struct {
		MediaID string `json:"mediaId"`
		Media   struct {
			Name          string `json:"name"`
			MediaMetadata struct {
				MediaStatus struct {
					MediaGenerationStatus string `json:"mediaGenerationStatus"`
				} `json:"mediaStatus"`
			} `json:"mediaMetadata"`
		} `json:"media"`
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		return parsedVideoUploadFinalize{}, fmt.Errorf("decode video upload response: %w", err)
	}
	mediaID := strings.TrimSpace(body.MediaID)
	if mediaID == "" {
		mediaID = strings.TrimSpace(body.Media.Name)
	}
	if mediaID == "" {
		return parsedVideoUploadFinalize{}, fmt.Errorf("video upload response missing mediaId")
	}
	return parsedVideoUploadFinalize{
		MediaID: mediaID,
		Status:  strings.TrimSpace(body.Media.MediaMetadata.MediaStatus.MediaGenerationStatus),
	}, nil
}

// parseFlowMediaStatus 从 as29s 媒体记录中读取处理状态码（1=处理中，3=就绪）。
func parseFlowMediaStatus(payload any) (status int, hasStatus bool, publicErr string) {
	publicErr = findPublicErrorCode(payload)
	var record []any
	if recs := extractVideoRecords(payload, ""); len(recs) > 0 {
		record = recs[0]
	} else {
		cur, ok := payload.([]any)
		if !ok || len(cur) == 0 {
			return 0, false, publicErr
		}
		for len(cur) <= 5 {
			inner, isNested := cur[0].([]any)
			if !isNested || len(inner) == 0 {
				break
			}
			cur = inner
		}
		record = cur
	}
	if len(record) <= 5 {
		return 0, false, publicErr
	}
	meta, ok := record[5].([]any)
	if !ok || len(meta) <= 8 {
		return 0, false, publicErr
	}
	statusBox, ok := meta[8].([]any)
	if !ok || len(statusBox) == 0 {
		return 0, false, publicErr
	}
	switch v := statusBox[0].(type) {
	case float64:
		n := int(v)
		if float64(n) == v {
			return n, true, publicErr
		}
	case int:
		return v, true, publicErr
	}
	return 0, false, publicErr
}

func buildVideoGenerationArgument(
	projectID string,
	resolved ResolvedVideoRequest,
	recaptchaToken string,
	uploadedMediaIDs []string,
	sourceVideoMediaID string,
) (rpcID string, argument []any, err error) {
	sessionID := strings.ToUpper(uuid.NewString())
	requestUUID := strings.ToUpper(uuid.NewString())
	batchUUID := strings.ToUpper(uuid.NewString())

	promptMessage := []any{nil, nil, []any{[]any{[]any{resolved.Prompt}}}}
	metadata := []any{nil, nil, nil, nil, sessionID, requestUUID}

	var request []any
	switch resolved.Mode {
	case VideoModeText:
		rpcID = rpcGenerateVideoText
		request = []any{
			promptMessage,
			resolved.UpstreamModel,
			resolved.AspectRatioEnum,
			nil,
			metadata,
			nil,
			nil,
			nil,
		}

	case VideoModeStartImage:
		if len(uploadedMediaIDs) != 1 || strings.TrimSpace(uploadedMediaIDs[0]) == "" {
			return "", nil, fmt.Errorf("%w: start-frame video generation requires 1 uploaded image mediaId", ErrInvalidParameter)
		}
		rpcID = rpcGenerateVideoStart
		request = []any{
			promptMessage,
			resolved.UpstreamModel,
			resolved.AspectRatioEnum,
			nil,
			[]any{nil, strings.TrimSpace(uploadedMediaIDs[0])},
			metadata,
			nil,
			nil,
			nil,
			nil,
		}

	case VideoModeStartEnd:
		if len(uploadedMediaIDs) != 2 || strings.TrimSpace(uploadedMediaIDs[0]) == "" || strings.TrimSpace(uploadedMediaIDs[1]) == "" {
			return "", nil, fmt.Errorf("%w: first/last-frame video generation requires 2 uploaded image mediaIds", ErrInvalidParameter)
		}
		rpcID = rpcGenerateVideoStartEnd
		request = []any{
			promptMessage,
			resolved.UpstreamModel,
			resolved.AspectRatioEnum,
			nil,
			[]any{nil, strings.TrimSpace(uploadedMediaIDs[0])},
			[]any{nil, strings.TrimSpace(uploadedMediaIDs[1])},
			metadata,
			nil,
			nil,
		}

	case VideoModeReferences:
		if len(uploadedMediaIDs) == 0 {
			return "", nil, fmt.Errorf("%w: multi-reference video generation requires at least 1 uploaded image mediaId", ErrInvalidParameter)
		}
		refs := make([]any, 0, len(uploadedMediaIDs))
		for _, id := range uploadedMediaIDs {
			trimmed := strings.TrimSpace(id)
			if trimmed == "" {
				return "", nil, fmt.Errorf("%w: empty uploaded reference mediaId", ErrInvalidParameter)
			}
			refs = append(refs, []any{nil, trimmed})
		}
		rpcID = rpcGenerateVideoReferences
		request = []any{
			promptMessage,
			refs,
			resolved.UpstreamModel,
			resolved.AspectRatioEnum,
			nil,
			metadata,
			nil,
			nil,
			nil,
			nil,
			nil,
			nil,
		}

	case VideoModeExtend:
		cleanSource := strings.TrimSpace(sourceVideoMediaID)
		if cleanSource == "" {
			return "", nil, fmt.Errorf("%w: extend video generation requires source video mediaId", ErrInvalidParameter)
		}
		rpcID = rpcExtendVideo
		request = []any{
			[]any{nil, cleanSource},
			promptMessage,
			resolved.UpstreamModel,
			resolved.AspectRatioEnum,
			nil,
			metadata,
			nil,
			nil,
		}

	default:
		return "", nil, fmt.Errorf("%w: unsupported video mode %q", ErrInvalidParameter, resolved.Mode)
	}

	envelope := []any{
		[]any{request},
		buildProjectContext(projectID, recaptchaToken),
		[]any{batchUUID, 2},
	}
	return rpcID, envelope, nil
}

type videoOperationRef struct {
	OperationID string
	ProjectID   string
	MediaName   string
}

type videoSubmissionResult struct {
	DirectURLs []string
	Operations []videoOperationRef
}

func parseVideoSubmissionPayload(payload any, projectID string) (videoSubmissionResult, error) {
	if urls := collectVideoURLs(payload); len(urls) > 0 {
		return videoSubmissionResult{DirectURLs: urls}, nil
	}
	records := extractVideoRecords(payload, projectID)
	if len(records) == 0 {
		records = extractVideoRecords(payload, "")
	}
	if len(records) == 0 {
		return videoSubmissionResult{}, fmt.Errorf("video generation RPC returned no operation records or video URLs")
	}
	ops := make([]videoOperationRef, 0, len(records))
	for _, rec := range records {
		opID, _ := rec[0].(string)
		recProj, _ := rec[1].(string)
		mediaName, _ := rec[2].(string)
		if strings.TrimSpace(recProj) == "" {
			recProj = projectID
		}
		if strings.TrimSpace(mediaName) == "" {
			mediaName = opID
		}
		ops = append(ops, videoOperationRef{
			OperationID: strings.TrimSpace(opID),
			ProjectID:   strings.TrimSpace(recProj),
			MediaName:   strings.TrimSpace(mediaName),
		})
	}
	return videoSubmissionResult{Operations: ops}, nil
}

type videoPollObservation struct {
	Completed        bool
	ReadyNeedsLookup bool
	ReadyOp          videoOperationRef
	VideoURLs        []string
	FailureCode      string
}

func matchSubmittedVideoOp(rec []any, ops []videoOperationRef) (videoOperationRef, bool) {
	if len(ops) == 0 {
		opID, _ := rec[0].(string)
		projID, _ := rec[1].(string)
		mediaName, _ := rec[2].(string)
		if strings.TrimSpace(mediaName) == "" {
			mediaName = opID
		}
		return videoOperationRef{
			OperationID: strings.TrimSpace(opID),
			ProjectID:   strings.TrimSpace(projID),
			MediaName:   strings.TrimSpace(mediaName),
		}, true
	}
	recOpID, _ := rec[0].(string)
	recMedia, _ := rec[2].(string)
	for _, op := range ops {
		if strings.EqualFold(strings.TrimSpace(recOpID), op.OperationID) ||
			(recMedia != "" && strings.EqualFold(strings.TrimSpace(recMedia), op.MediaName)) {
			return op, true
		}
	}
	return videoOperationRef{}, false
}

func parseVideoStatusPayload(payload any, ops []videoOperationRef) videoPollObservation {
	records := extractVideoRecords(payload, "")
	for _, rec := range records {
		matchedOp, ok := matchSubmittedVideoOp(rec, ops)
		if !ok {
			continue
		}
		if urls := collectVideoURLs(rec); len(urls) > 0 {
			return videoPollObservation{
				Completed: true,
				VideoURLs: urls,
			}
		}
		if errCode := findPublicErrorCode(rec); errCode != "" {
			return videoPollObservation{FailureCode: errCode}
		}
		if status, hasStatus, _ := parseFlowMediaStatus(rec); hasStatus && status == flowMediaStatusReady {
			return videoPollObservation{ReadyNeedsLookup: true, ReadyOp: matchedOp}
		}
		if containsStringToken(rec, "MEDIA_GENERATION_STATUS_SUCCESSFUL") {
			return videoPollObservation{ReadyNeedsLookup: true, ReadyOp: matchedOp}
		}
		if containsStringToken(rec, "MEDIA_GENERATION_STATUS_FAILED") {
			return videoPollObservation{FailureCode: "MEDIA_GENERATION_STATUS_FAILED"}
		}
	}

	if urls := collectVideoURLs(payload); len(urls) > 0 {
		return videoPollObservation{
			Completed: true,
			VideoURLs: urls,
		}
	}
	if errCode := findPublicErrorCode(payload); errCode != "" {
		return videoPollObservation{FailureCode: errCode}
	}
	if containsStringToken(payload, "MEDIA_GENERATION_STATUS_FAILED") {
		return videoPollObservation{FailureCode: "MEDIA_GENERATION_STATUS_FAILED"}
	}
	if len(ops) > 0 && containsStringToken(payload, "MEDIA_GENERATION_STATUS_SUCCESSFUL") {
		return videoPollObservation{ReadyNeedsLookup: true, ReadyOp: ops[0]}
	}
	return videoPollObservation{}
}

func extractVideoRecords(payload any, expectedProjectID string) [][]any {
	var records [][]any
	seen := make(map[string]struct{})
	cleanExpected := strings.TrimSpace(expectedProjectID)

	var walk func(any)
	walk = func(node any) {
		switch val := node.(type) {
		case []any:
			if len(val) >= 3 && isUUIDString(val[0]) && isUUIDString(val[2]) {
				recProj, _ := val[1].(string)
				recProj = strings.TrimSpace(recProj)
				if cleanExpected == "" || strings.EqualFold(recProj, cleanExpected) {
					opID := strings.ToLower(strings.TrimSpace(val[0].(string)))
					if _, exists := seen[opID]; !exists {
						seen[opID] = struct{}{}
						records = append(records, val)
					}
					return
				}
			}
			for _, item := range val {
				walk(item)
			}
		case map[string]any:
			for _, item := range val {
				walk(item)
			}
		}
	}
	walk(payload)
	return records
}

func isUUIDString(v any) bool {
	s, ok := v.(string)
	if !ok {
		return false
	}
	_, err := uuid.Parse(strings.TrimSpace(s))
	return err == nil
}

func findPublicErrorCode(v any) string {
	switch val := v.(type) {
	case string:
		trimmed := strings.TrimSpace(val)
		if strings.HasPrefix(trimmed, "PUBLIC_ERROR_") || strings.HasPrefix(trimmed, "ERROR_") {
			return trimmed
		}
	case []any:
		for _, item := range val {
			if code := findPublicErrorCode(item); code != "" {
				return code
			}
		}
	case map[string]any:
		for _, item := range val {
			if code := findPublicErrorCode(item); code != "" {
				return code
			}
		}
	}
	return ""
}

func containsStringToken(v any, target string) bool {
	switch val := v.(type) {
	case string:
		return strings.EqualFold(strings.TrimSpace(val), target)
	case []any:
		for _, item := range val {
			if containsStringToken(item, target) {
				return true
			}
		}
	case map[string]any:
		for _, item := range val {
			if containsStringToken(item, target) {
				return true
			}
		}
	}
	return false
}

func collectVideoURLs(v any) []string {
	var out []string
	seen := make(map[string]struct{})
	var walk func(any)
	walk = func(node any) {
		switch val := node.(type) {
		case string:
			trimmed := strings.TrimSpace(val)
			if isFlowVideoURL(trimmed) {
				if _, exists := seen[trimmed]; !exists {
					seen[trimmed] = struct{}{}
					out = append(out, trimmed)
				}
			}
		case []any:
			for _, item := range val {
				walk(item)
			}
		case map[string]any:
			for _, item := range val {
				walk(item)
			}
		}
	}
	walk(v)
	return out
}

func isFlowVideoURL(raw string) bool {
	if raw == "" || hasWhitespaceOrControl(raw) {
		return false
	}
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Host == "" || parsed.Hostname() == "" {
		return false
	}
	lowerPath := strings.ToLower(parsed.Path)
	if strings.Contains(lowerPath, "/image/") {
		return false
	}
	if !strings.Contains(lowerPath, "/video/") && !strings.HasSuffix(lowerPath, ".mp4") {
		return false
	}
	switch strings.ToLower(parsed.Scheme) {
	case "https":
		return true
	case "http":
		return isLoopbackHost(parsed.Hostname())
	default:
		return false
	}
}
