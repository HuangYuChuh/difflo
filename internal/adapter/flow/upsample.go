package flow

import (
	"context"
	"encoding/base64"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/HuangYuChuh/difflo/internal/staging"
)

const (
	rpcUpsampleImage2K4K = "SPrCad"
	rpcUpsampleImage8K   = "LcEY2c"

	upsampleRes2K = 1
	upsampleRes4K = 2
	upsampleRes8K = 3

	maxUpsamplePollAttempts     = 40
	defaultUpsamplePollInterval = 2 * time.Second
	stagedAssetURLPathPrefix    = "/v1/media/assets/"

	// Minimum length for a candidate raw base64 image string to avoid confusing
	// short identifiers/tokens with encoded image payloads.
	minRawBase64ImageLen = 32
)

type upsampleSpec struct {
	rpcID   string
	resEnum int
	isAsync bool
}

func needsUpsample(resolution string) bool {
	_, ok := upsampleSpecFor(resolution)
	return ok
}

func upsampleSpecFor(resolution string) (upsampleSpec, bool) {
	switch strings.ToLower(strings.TrimSpace(resolution)) {
	case "2k":
		return upsampleSpec{rpcID: rpcUpsampleImage2K4K, resEnum: upsampleRes2K, isAsync: false}, true
	case "4k":
		return upsampleSpec{rpcID: rpcUpsampleImage2K4K, resEnum: upsampleRes4K, isAsync: false}, true
	case "8k":
		return upsampleSpec{rpcID: rpcUpsampleImage8K, resEnum: upsampleRes8K, isAsync: true}, true
	default:
		return upsampleSpec{}, false
	}
}

func (a *Adapter) upsampleImages(
	ctx context.Context,
	accountID string,
	acc accountRuntime,
	projectID string,
	resolved ResolvedImageRequest,
	pairs []mediaPair,
	excludedUUIDs map[string]struct{},
	secretsMu *sync.Mutex,
	allSecrets *[]string,
) ([]string, error) {
	spec, ok := upsampleSpecFor(resolved.Resolution)
	if !ok {
		return nil, fmt.Errorf("%w: unsupported upsample resolution %q", ErrInvalidParameter, resolved.Resolution)
	}
	if len(pairs) == 0 {
		return nil, &APIError{
			Kind:    ErrUpstreamTransient,
			Code:    "flow_upstream_transient",
			Message: fmt.Sprintf("%s upsample aborted: ogiZ0b returned no media pairs", resolved.Resolution),
			Sent:    true,
		}
	}
	for i, pair := range pairs {
		if strings.TrimSpace(pair.mediaID) == "" {
			return nil, &APIError{
				Kind:    ErrUpstreamTransient,
				Code:    "flow_upstream_transient",
				Message: fmt.Sprintf("%s upsample aborted: generated image[%d] missing mediaID", resolved.Resolution, i),
				Sent:    true,
			}
		}
	}

	results := make([]string, len(pairs))
	if len(pairs) == 1 {
		out, err := a.upsampleOne(ctx, accountID, acc, projectID, resolved.Resolution, spec, pairs[0].mediaID, excludedUUIDs, secretsMu, allSecrets)
		if err != nil {
			return nil, err
		}
		results[0] = out
		return results, nil
	}

	subCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		wg       sync.WaitGroup
		errMu    sync.Mutex
		firstErr error
	)
	recordErr := func(err error) {
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
			cancel()
		}
		errMu.Unlock()
	}

	for idx, pair := range pairs {
		wg.Add(1)
		go func(i int, mediaID string) {
			defer wg.Done()
			if subCtx.Err() != nil {
				recordErr(subCtx.Err())
				return
			}
			out, err := a.upsampleOne(subCtx, accountID, acc, projectID, resolved.Resolution, spec, mediaID, excludedUUIDs, secretsMu, allSecrets)
			if err != nil {
				recordErr(err)
				return
			}
			results[i] = out
		}(idx, pair.mediaID)
	}
	wg.Wait()

	if firstErr != nil {
		return nil, firstErr
	}
	return results, nil
}

func (a *Adapter) upsampleOne(
	ctx context.Context,
	accountID string,
	acc accountRuntime,
	projectID string,
	resolution string,
	spec upsampleSpec,
	mediaID string,
	excludedUUIDs map[string]struct{},
	secretsMu *sync.Mutex,
	allSecrets *[]string,
) (string, error) {
	capReq := CaptchaRequest{
		WebsiteURL: DefaultBaseURL + "/project/" + projectID,
		WebsiteKey: DefaultRecaptchaSiteKey,
		PageAction: ImageGenerationAction,
		HTTPClient: acc.captchaClient,
	}
	sourcePath := "/project/" + projectID

	payload, err := retryOnCaptchaRejection(ctx, a.captcha, capReq, secretsMu, allSecrets, func(sol CaptchaSolution) (any, error) {
		arg := []any{mediaID, spec.resEnum, buildProjectContext(projectID, sol.Token)}
		secrets := snapshotSecretsLocked(secretsMu, allSecrets)
		resPayload, _, rpcErr := a.client.CallRPC(
			ctx,
			accountID,
			acc.baseURL,
			acc.cfg.VaultKey,
			acc.httpClient,
			spec.rpcID,
			arg,
			sourcePath,
			sol.UserAgent,
			secrets...,
		)
		return resPayload, rpcErr
	})
	if err != nil {
		return "", err
	}

	if out, ok, parseErr := a.extractUpsampledMedia(ctx, payload, mediaID, resolution, excludedUUIDs); parseErr != nil {
		return "", parseErr
	} else if ok {
		return out, nil
	}

	if spec.isAsync {
		asyncExclude := map[string]struct{}{
			strings.ToLower(strings.TrimSpace(projectID)): {},
			strings.ToLower(strings.TrimSpace(mediaID)):   {},
		}
		targetUUID := findFirstUUID(payload, asyncExclude)
		if targetUUID == "" {
			return "", &APIError{
				Kind:    ErrUpstreamTransient,
				Code:    "flow_upstream_transient",
				Message: fmt.Sprintf("%s upsample (%s) returned empty media payload", resolution, spec.rpcID),
				Sent:    true,
			}
		}
		return a.pollUpsampleMedia(ctx, accountID, acc, projectID, resolution, targetUUID, excludedUUIDs, secretsMu, allSecrets)
	}

	return "", &APIError{
		Kind:    ErrUpstreamTransient,
		Code:    "flow_upstream_transient",
		Message: fmt.Sprintf("%s upsample (%s) returned no image URL or base64 data", resolution, spec.rpcID),
		Sent:    true,
	}
}

func (a *Adapter) pollUpsampleMedia(
	ctx context.Context,
	accountID string,
	acc accountRuntime,
	projectID string,
	resolution string,
	targetUUID string,
	excludedUUIDs map[string]struct{},
	secretsMu *sync.Mutex,
	allSecrets *[]string,
) (string, error) {
	pollInterval := a.upsamplePollInterval
	if pollInterval <= 0 {
		pollInterval = defaultUpsamplePollInterval
	}
	resolvePath := "/project/" + projectID + "/edit/" + targetUUID

	for attempt := 0; attempt < maxUpsamplePollAttempts; attempt++ {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return "", ctxErr
		}
		secrets := snapshotSecretsLocked(secretsMu, allSecrets)
		payload, _, err := a.client.CallRPC(
			ctx,
			accountID,
			acc.baseURL,
			acc.cfg.VaultKey,
			acc.httpClient,
			rpcResolveMedia,
			[]any{targetUUID},
			resolvePath,
			"",
			secrets...,
		)
		if err != nil {
			if ctx.Err() != nil || isExplicitUpstreamRejection(err) {
				return "", err
			}
		} else {
			if out, ok, parseErr := a.extractUpsampledMedia(ctx, payload, targetUUID, resolution, excludedUUIDs); parseErr != nil {
				return "", parseErr
			} else if ok {
				return out, nil
			}
		}
		if attempt+1 == maxUpsamplePollAttempts {
			break
		}
		if err := sleepWithContext(ctx, pollInterval); err != nil {
			return "", err
		}
	}

	return "", &APIError{
		Kind:    ErrUpstreamTransient,
		Code:    "flow_upstream_transient",
		Message: fmt.Sprintf("%s upsample polling timed out for media %s", resolution, targetUUID),
		Sent:    true,
	}
}

func (a *Adapter) extractUpsampledMedia(
	ctx context.Context,
	payload any,
	mediaID string,
	resolution string,
	excludedUUIDs map[string]struct{},
) (string, bool, error) {
	if u := pickResolvedImageURL(payload, mediaID, excludedUUIDs); u != "" {
		return u, true, nil
	}
	decoded, mimeType, ok := extractBase64Image(payload)
	if !ok {
		return "", false, nil
	}
	if a.assets != nil {
		ext := extForImageMime(mimeType)
		filename := fmt.Sprintf("flow_%s_%s%s", strings.ToLower(strings.TrimSpace(resolution)), shortMediaID(mediaID), ext)
		meta, err := a.assets.Save(ctx, filename, mimeType, decoded)
		if err != nil {
			return "", false, fmt.Errorf("flow: save upsampled %s image: %w", resolution, err)
		}
		return stagedAssetURLPathPrefix + meta.AssetID, true, nil
	}
	return "data:" + mimeType + ";base64," + base64.StdEncoding.EncodeToString(decoded), true, nil
}

func extractBase64Image(node any) ([]byte, string, bool) {
	switch val := node.(type) {
	case string:
		decoded, mimeType, ok := tryDecodeBase64Image(val)
		if ok {
			return decoded, mimeType, true
		}
	case []any:
		for _, item := range val {
			if decoded, mimeType, ok := extractBase64Image(item); ok {
				return decoded, mimeType, true
			}
		}
	case map[string]any:
		for _, item := range val {
			if decoded, mimeType, ok := extractBase64Image(item); ok {
				return decoded, mimeType, true
			}
		}
	}
	return nil, "", false
}

func tryDecodeBase64Image(raw string) ([]byte, string, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, "", false
	}
	b64Part := trimmed
	if strings.HasPrefix(strings.ToLower(trimmed), "data:") {
		comma := strings.IndexByte(trimmed, ',')
		if comma < 0 {
			return nil, "", false
		}
		header := strings.ToLower(trimmed[len("data:"):comma])
		if !strings.Contains(header, ";base64") {
			return nil, "", false
		}
		b64Part = trimmed[comma+1:]
	} else if len(trimmed) < minRawBase64ImageLen {
		return nil, "", false
	} else if strings.HasPrefix(trimmed, "http://") || strings.HasPrefix(trimmed, "https://") {
		return nil, "", false
	}

	cleaned := stripWhitespace(b64Part)
	if cleaned == "" {
		return nil, "", false
	}

	var (
		decoded []byte
		err     error
	)
	decoded, err = base64.StdEncoding.DecodeString(cleaned)
	if err != nil {
		decoded, err = base64.RawStdEncoding.DecodeString(strings.TrimRight(cleaned, "="))
		if err != nil {
			return nil, "", false
		}
	}
	mimeType, detectErr := staging.DetectMimeType(decoded)
	if detectErr != nil || !isSupportedImageMime(mimeType) {
		return nil, "", false
	}
	return decoded, mimeType, true
}

func stripWhitespace(s string) string {
	if !strings.ContainsAny(s, " \t\r\n") {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case ' ', '\t', '\r', '\n':
			continue
		default:
			b.WriteByte(s[i])
		}
	}
	return b.String()
}

func extForImageMime(mimeType string) string {
	switch mimeType {
	case staging.MimeJPEG:
		return ".jpg"
	case staging.MimeWebP:
		return ".webp"
	default:
		return ".png"
	}
}

func shortMediaID(mediaID string) string {
	clean := strings.ReplaceAll(strings.TrimSpace(mediaID), "-", "")
	if len(clean) > 12 {
		return clean[:12]
	}
	if clean == "" {
		return "output"
	}
	return clean
}
