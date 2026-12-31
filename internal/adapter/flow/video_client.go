package flow

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/staging"
)

const (
	maxConsecutiveVideoPollErrors = 3
	maxVideoUploadResponseBytes   = 2 << 20
)

func (a *Adapter) resolveVideoWithAssets(ctx context.Context, spec domain.JobSpec) (ResolvedVideoRequest, error) {
	refMimes := make([]string, 0, len(spec.ReferenceIDs))
	for idx, rawID := range spec.ReferenceIDs {
		trimmed := strings.TrimSpace(rawID)
		if trimmed == "" {
			return ResolvedVideoRequest{}, fmt.Errorf("%w: reference_ids[%d] must not be empty", ErrInvalidParameter, idx)
		}
		if a.assets == nil {
			return ResolvedVideoRequest{}, fmt.Errorf("%w: asset store is not configured for reference media", ErrInvalidParameter)
		}
		meta, err := a.assets.Stat(ctx, trimmed)
		if err != nil {
			if errors.Is(err, staging.ErrInvalidAssetID) || errors.Is(err, staging.ErrAssetNotFound) || errors.Is(err, staging.ErrUnsupportedFormat) {
				return ResolvedVideoRequest{}, fmt.Errorf("%w: %w", ErrInvalidParameter, err)
			}
			return ResolvedVideoRequest{}, err
		}
		refMimes = append(refMimes, meta.MimeType)
	}
	return ResolveVideoModel(spec, refMimes)
}

func (a *Adapter) submitVideo(
	ctx context.Context,
	accountID string,
	acc accountRuntime,
	resolved ResolvedVideoRequest,
	idemKey string,
) (adapter.UpstreamReceipt, error) {
	startedAt := time.Now()
	if receipt, handled, err := a.checkExistingJournal(ctx, accountID, idemKey); handled {
		return receipt, err
	}

	projectID, err := a.ensureProject(ctx, accountID, acc)
	if err != nil {
		a.recordRequestLog(ctx, accountID, resolved.Model, string(domain.MediaVideo), startedAt, "failed", err, acc.secrets...)
		return adapter.UpstreamReceipt{}, fmt.Errorf("%w: %w", adapter.ErrSubmitRejectedBeforeCommit, err)
	}

	if a.captcha == nil {
		capErr := fmt.Errorf("%w: captcha solver is not configured", ErrCaptchaFailed)
		a.recordRequestLog(ctx, accountID, resolved.Model, string(domain.MediaVideo), startedAt, "failed", capErr, acc.secrets...)
		return adapter.UpstreamReceipt{}, fmt.Errorf("%w: %w", adapter.ErrSubmitRejectedBeforeCommit, capErr)
	}

	allSecrets := slices.Clone(acc.secrets)
	var uploadedMediaIDs []string
	sourceVideoMediaID := resolved.DirectSourceVideoUID

	if resolved.Mode == VideoModeExtend {
		if len(resolved.ReferenceAssetIDs) == 1 {
			if a.assets == nil {
				return adapter.UpstreamReceipt{}, fmt.Errorf("%w: %w: asset store is not configured", adapter.ErrSubmitRejectedBeforeCommit, ErrInvalidParameter)
			}
			assetData, loadErr := a.assets.Load(ctx, resolved.ReferenceAssetIDs[0])
			if loadErr != nil {
				if errors.Is(loadErr, staging.ErrInvalidAssetID) || errors.Is(loadErr, staging.ErrAssetNotFound) {
					return adapter.UpstreamReceipt{}, fmt.Errorf("%w: %w: %w", adapter.ErrSubmitRejectedBeforeCommit, ErrInvalidParameter, loadErr)
				}
				return adapter.UpstreamReceipt{}, fmt.Errorf("%w: %w", adapter.ErrSubmitRejectedBeforeCommit, loadErr)
			}
			uploadCtx, uploadCancel := context.WithTimeout(ctx, a.videoSubmitTimeout)
			uploadedVidID, upErr := a.client.UploadVideo(
				uploadCtx,
				accountID,
				acc.baseURL,
				acc.cfg.VaultKey,
				acc.httpClient,
				projectID,
				assetData,
				a.videoPollInterval,
				allSecrets...,
			)
			uploadCancel()
			if upErr != nil {
				a.recordRequestLog(ctx, accountID, resolved.Model, string(domain.MediaVideo), startedAt, "failed", upErr, allSecrets...)
				return adapter.UpstreamReceipt{}, fmt.Errorf("%w: %w", adapter.ErrSubmitRejectedBeforeCommit, upErr)
			}
			sourceVideoMediaID = uploadedVidID
		}
	} else if len(resolved.ReferenceAssetIDs) > 0 {
		if a.assets == nil {
			return adapter.UpstreamReceipt{}, fmt.Errorf("%w: %w: asset store is not configured", adapter.ErrSubmitRejectedBeforeCommit, ErrInvalidParameter)
		}
		uploadedByAsset := make(map[string]string, len(resolved.ReferenceAssetIDs))
		uploadedMediaIDs = make([]string, 0, len(resolved.ReferenceAssetIDs))
		for _, assetID := range resolved.ReferenceAssetIDs {
			if cachedMediaID, exists := uploadedByAsset[assetID]; exists {
				uploadedMediaIDs = append(uploadedMediaIDs, cachedMediaID)
				continue
			}
			assetData, loadErr := a.assets.Load(ctx, assetID)
			if loadErr != nil {
				if errors.Is(loadErr, staging.ErrInvalidAssetID) || errors.Is(loadErr, staging.ErrAssetNotFound) {
					return adapter.UpstreamReceipt{}, fmt.Errorf("%w: %w: %w", adapter.ErrSubmitRejectedBeforeCommit, ErrInvalidParameter, loadErr)
				}
				return adapter.UpstreamReceipt{}, fmt.Errorf("%w: %w", adapter.ErrSubmitRejectedBeforeCommit, loadErr)
			}
			upSol, capErr := a.captcha.Solve(ctx, CaptchaRequest{
				WebsiteURL: DefaultBaseURL + "/project/" + projectID,
				WebsiteKey: DefaultRecaptchaSiteKey,
				PageAction: UploadImageAction,
				HTTPClient: acc.captchaClient,
			})
			if capErr != nil {
				a.recordRequestLog(ctx, accountID, resolved.Model, string(domain.MediaVideo), startedAt, "failed", capErr, allSecrets...)
				return adapter.UpstreamReceipt{}, fmt.Errorf("%w: %w", adapter.ErrSubmitRejectedBeforeCommit, capErr)
			}
			if upSol.Token != "" {
				allSecrets = append(allSecrets, upSol.Token)
			}
			mediaID, upErr := a.client.UploadImage(
				ctx,
				accountID,
				acc.baseURL,
				acc.cfg.VaultKey,
				acc.httpClient,
				projectID,
				assetData,
				upSol,
				allSecrets...,
			)
			if upErr != nil {
				a.recordRequestLog(ctx, accountID, resolved.Model, string(domain.MediaVideo), startedAt, "failed", upErr, allSecrets...)
				return adapter.UpstreamReceipt{}, fmt.Errorf("%w: %w", adapter.ErrSubmitRejectedBeforeCommit, upErr)
			}
			uploadedByAsset[assetID] = mediaID
			uploadedMediaIDs = append(uploadedMediaIDs, mediaID)
		}
	}

	sol, err := a.captcha.Solve(ctx, CaptchaRequest{
		WebsiteURL: DefaultBaseURL + "/project/" + projectID,
		WebsiteKey: DefaultRecaptchaSiteKey,
		PageAction: VideoGenerationAction,
		HTTPClient: acc.captchaClient,
	})
	if err != nil {
		a.recordRequestLog(ctx, accountID, resolved.Model, string(domain.MediaVideo), startedAt, "failed", err, allSecrets...)
		return adapter.UpstreamReceipt{}, fmt.Errorf("%w: %w", adapter.ErrSubmitRejectedBeforeCommit, err)
	}
	if sol.Token != "" {
		allSecrets = append(allSecrets, sol.Token)
	}

	jobID := "flow_" + uuid.NewString()
	if err := a.journal.ClaimInFlight(ctx, accountID, idemKey, jobID, projectID, resolved.Model); err != nil {
		if errors.Is(err, ErrAlreadyRecorded) {
			if receipt, handled, lookupErr := a.checkExistingJournal(ctx, accountID, idemKey); handled {
				return receipt, lookupErr
			}
			return adapter.UpstreamReceipt{}, fmt.Errorf("%w: %w", adapter.ErrSubmitUncertain, err)
		}
		return adapter.UpstreamReceipt{}, err
	}

	genCtx, genCancel := context.WithTimeout(ctx, a.videoSubmitTimeout)
	mediaURLs, _, genErr := a.client.GenerateVideo(
		genCtx,
		accountID,
		acc.baseURL,
		acc.cfg.VaultKey,
		acc.httpClient,
		projectID,
		resolved,
		sol,
		uploadedMediaIDs,
		sourceVideoMediaID,
		a.videoPollInterval,
		allSecrets...,
	)
	genCancel()

	if genErr == nil && len(mediaURLs) > 0 {
		if err := a.journal.MarkCompleted(ctx, idemKey, jobID, mediaURLs); err != nil {
			a.recordRequestLog(ctx, accountID, resolved.Model, string(domain.MediaVideo), startedAt, "failed", err, allSecrets...)
			return adapter.UpstreamReceipt{}, fmt.Errorf("flow: persist completed video result: %w", err)
		}
		a.recordRequestLog(ctx, accountID, resolved.Model, string(domain.MediaVideo), startedAt, "succeeded", nil)
		return adapter.UpstreamReceipt{
			Provider:      ProviderName,
			AccountID:     accountID,
			UpstreamJobID: jobID,
		}, nil
	}

	if genErr == nil {
		genErr = fmt.Errorf("%w: video generation returned empty media list", ErrUpstreamTransient)
	}

	if isExplicitUpstreamRejection(genErr) {
		errCode := errorCodeFor(genErr)
		errText := redactSecrets(genErr.Error(), allSecrets...)
		_ = a.journal.MarkFailed(ctx, idemKey, jobID, errCode, errText)
		a.recordRequestLog(ctx, accountID, resolved.Model, string(domain.MediaVideo), startedAt, "failed", errors.New(errText), allSecrets...)
		return adapter.UpstreamReceipt{}, genErr
	}

	redactedErr := redactSecrets(genErr.Error(), allSecrets...)
	_ = a.journal.MarkUncertain(ctx, idemKey, jobID, redactedErr)
	a.recordRequestLog(ctx, accountID, resolved.Model, string(domain.MediaVideo), startedAt, "uncertain", errors.New(redactedErr), allSecrets...)
	return adapter.UpstreamReceipt{}, fmt.Errorf("%w: %s", adapter.ErrSubmitUncertain, redactedErr)
}

// UploadImage 通过 maseQ RPC 将暂存的参考图上传到账号 Flow 项目中并返回媒体 UUID。
func (c *rpcClient) UploadImage(
	ctx context.Context,
	accountID string,
	baseURL *url.URL,
	vaultKey string,
	httpClient *http.Client,
	projectID string,
	asset staging.AssetData,
	captcha CaptchaSolution,
	extraSecrets ...string,
) (string, error) {
	secrets := append(slices.Clone(extraSecrets), captcha.Token)
	arg := buildUploadImageArgument(projectID, captcha.Token, asset.Meta.MimeType, asset.Meta.Filename, asset.Data)
	sourcePath := "/project/" + projectID

	payload, sent, err := c.CallRPC(ctx, accountID, baseURL, vaultKey, httpClient, rpcUploadImage, arg, sourcePath, captcha.UserAgent, secrets...)
	if err != nil {
		return "", err
	}

	mediaID := extractUploadedImageMediaID(payload, projectID)
	if mediaID == "" {
		return "", &APIError{
			Kind:    ErrUpstreamTransient,
			Code:    "flow_upstream_transient",
			Message: "image upload response missing mediaId",
			Sent:    sent,
		}
	}
	return mediaID, nil
}

// UploadVideo 通过 Flow 可恢复视频上传协议将源视频上传到项目，并轮询 as29s 直至媒体处理就绪。
func (c *rpcClient) UploadVideo(
	ctx context.Context,
	accountID string,
	baseURL *url.URL,
	vaultKey string,
	httpClient *http.Client,
	projectID string,
	asset staging.AssetData,
	pollInterval time.Duration,
	extraSecrets ...string,
) (string, error) {
	if len(asset.Data) == 0 {
		return "", fmt.Errorf("%w: source video payload must not be empty", ErrInvalidParameter)
	}
	if pollInterval <= 0 {
		pollInterval = DefaultVideoPollInterval
	}

	basePath := strings.TrimRight(baseURL.Path, "/")
	uploadRelPath := flowVideoUploadPathPrefix + projectID
	cookieHeader, sess, cookies, secrets, err := c.loadAccountSession(ctx, accountID, vaultKey, DefaultBaseURL+uploadRelPath, extraSecrets)
	if err != nil {
		return "", err
	}
	origCookies := slices.Clone(cookies)
	now := c.now()

	filename := strings.TrimSpace(asset.Meta.Filename)
	if filename == "" {
		filename = fmt.Sprintf("difflo_%s.mp4", strings.ReplaceAll(uuid.NewString(), "-", "")[:12])
	}

	startURL := *baseURL
	startURL.Path = basePath + uploadRelPath
	startURL.RawQuery = ""
	startURL.Fragment = ""

	origin := baseURL.Scheme + "://" + baseURL.Host
	referer := *baseURL
	referer.Path = basePath + "/"
	referer.RawQuery = ""
	referer.Fragment = ""

	client := noRedirectClient(httpClient)

	startReq, err := http.NewRequestWithContext(ctx, http.MethodPost, startURL.String(), nil)
	if err != nil {
		return "", fmt.Errorf("flow: build video upload start request: %s", redactSecrets(err.Error(), secrets...))
	}
	if cookieHeader != "" {
		startReq.Header.Set("Cookie", cookieHeader)
	}
	startReq.Header.Set("Accept", "*/*")
	startReq.Header.Set("Content-Type", "application/x-www-form-urlencoded;charset=UTF-8")
	startReq.Header.Set("Origin", origin)
	startReq.Header.Set("Referer", referer.String())
	startReq.Header.Set("User-Agent", chooseUserAgent(""))
	startReq.Header.Set("X-Goog-Upload-Command", "start")
	startReq.Header.Set("X-Goog-Upload-Protocol", "resumable")
	startReq.Header.Set("X-Goog-Upload-Header-Content-Length", strconv.Itoa(len(asset.Data)))
	startReq.Header.Set("slug", filename)

	startResp, err := client.Do(startReq)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return "", fmt.Errorf("%w: %s", ctxErr, redactSecrets(err.Error(), secrets...))
		}
		return "", &APIError{
			Kind:    ErrUpstreamTransient,
			Code:    "flow_upstream_transient",
			Message: redactSecrets(err.Error(), secrets...),
		}
	}
	if authErr := c.checkAuthResponse(accountID, sess, startResp); authErr != nil {
		_, _ = io.Copy(io.Discard, io.LimitReader(startResp.Body, 64<<10))
		_ = startResp.Body.Close()
		return "", &APIError{
			Kind:       ErrUnauthorized,
			Cause:      authErr,
			StatusCode: startResp.StatusCode,
			Code:       "flow_unauthorized",
			Message:    redactSecrets(authErr.Error(), secrets...),
		}
	}
	cookies = ApplySetCookies(cookies, startResp.Cookies(), flowCookieHost, now)
	secrets = appendCookieSecrets(secrets, cookies)
	startBody, startReadErr := io.ReadAll(io.LimitReader(startResp.Body, maxVideoUploadResponseBytes+1))
	_ = startResp.Body.Close()
	if startReadErr != nil {
		c.persistRotatedCookies(accountID, vaultKey, sess, origCookies, cookies, now)
		return "", &APIError{
			Kind:    ErrUpstreamTransient,
			Code:    "flow_upstream_transient",
			Message: redactSecrets(startReadErr.Error(), secrets...),
		}
	}
	if len(startBody) > maxVideoUploadResponseBytes {
		c.persistRotatedCookies(accountID, vaultKey, sess, origCookies, cookies, now)
		return "", &APIError{
			Kind:    ErrUpstreamTransient,
			Code:    "flow_upstream_transient",
			Message: "video upload start response exceeded size limit",
		}
	}

	if startResp.StatusCode >= 300 && startResp.StatusCode < 400 {
		c.persistRotatedCookies(accountID, vaultKey, sess, origCookies, cookies, now)
		return "", &APIError{
			Kind:       ErrUnauthorized,
			StatusCode: startResp.StatusCode,
			Code:       "flow_unauthorized",
			Message:    "video upload start redirected to authentication",
		}
	}
	if startResp.StatusCode >= 400 {
		c.persistRotatedCookies(accountID, vaultKey, sess, origCookies, cookies, now)
		return "", classifyHTTPError(startResp.StatusCode, startBody, false, secrets...)
	}

	rawUploadURL := strings.TrimSpace(startResp.Header.Get("X-Goog-Upload-URL"))
	if rawUploadURL == "" {
		c.persistRotatedCookies(accountID, vaultKey, sess, origCookies, cookies, now)
		return "", &APIError{
			Kind:    ErrUpstreamTransient,
			Code:    "flow_upstream_transient",
			Message: "video upload start response missing X-Goog-Upload-URL",
		}
	}
	uploadURL, parseErr := startURL.Parse(rawUploadURL)
	if parseErr != nil || !strings.EqualFold(uploadURL.Scheme, baseURL.Scheme) ||
		!strings.EqualFold(uploadURL.Host, baseURL.Host) || !strings.Contains(uploadURL.Path, "/upload/") {
		c.persistRotatedCookies(accountID, vaultKey, sess, origCookies, cookies, now)
		return "", &APIError{
			Kind:    ErrUpstreamTransient,
			Code:    "flow_upstream_transient",
			Message: "video upload start returned invalid upload target URL",
		}
	}

	finalizeCookiePath := uploadURL.Path
	if basePath != "" && strings.HasPrefix(finalizeCookiePath, basePath+"/") {
		finalizeCookiePath = strings.TrimPrefix(finalizeCookiePath, basePath)
	}
	if !strings.HasPrefix(finalizeCookiePath, "/") {
		finalizeCookiePath = uploadRelPath
	}

	finalReq, err := http.NewRequestWithContext(ctx, http.MethodPost, uploadURL.String(), bytes.NewReader(asset.Data))
	if err != nil {
		c.persistRotatedCookies(accountID, vaultKey, sess, origCookies, cookies, now)
		return "", fmt.Errorf("flow: build video upload finalize request: %s", redactSecrets(err.Error(), secrets...))
	}
	if hdr := CookieHeaderForURL(cookies, DefaultBaseURL+finalizeCookiePath, now); hdr != "" {
		finalReq.Header.Set("Cookie", hdr)
	}
	finalReq.Header.Set("Accept", "*/*")
	finalReq.Header.Set("Content-Type", "application/x-www-form-urlencoded;charset=UTF-8")
	finalReq.Header.Set("Origin", origin)
	finalReq.Header.Set("Referer", referer.String())
	finalReq.Header.Set("User-Agent", chooseUserAgent(""))
	finalReq.Header.Set("X-Goog-Upload-Command", "upload, finalize")
	finalReq.Header.Set("X-Goog-Upload-Offset", "0")
	finalReq.Header.Set("slug", filename)

	finalResp, err := client.Do(finalReq)
	if err != nil {
		c.persistRotatedCookies(accountID, vaultKey, sess, origCookies, cookies, now)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return "", fmt.Errorf("%w: %s", ctxErr, redactSecrets(err.Error(), secrets...))
		}
		return "", &APIError{
			Kind:    ErrUpstreamTransient,
			Code:    "flow_upstream_transient",
			Message: redactSecrets(err.Error(), secrets...),
		}
	}
	if authErr := c.checkAuthResponse(accountID, sess, finalResp); authErr != nil {
		_, _ = io.Copy(io.Discard, io.LimitReader(finalResp.Body, 64<<10))
		_ = finalResp.Body.Close()
		c.persistRotatedCookies(accountID, vaultKey, sess, origCookies, cookies, now)
		return "", &APIError{
			Kind:       ErrUnauthorized,
			Cause:      authErr,
			StatusCode: finalResp.StatusCode,
			Code:       "flow_unauthorized",
			Message:    redactSecrets(authErr.Error(), secrets...),
		}
	}
	cookies = ApplySetCookies(cookies, finalResp.Cookies(), flowCookieHost, now)
	secrets = appendCookieSecrets(secrets, cookies)
	finalBody, readErr := io.ReadAll(io.LimitReader(finalResp.Body, maxVideoUploadResponseBytes+1))
	_ = finalResp.Body.Close()
	c.persistRotatedCookies(accountID, vaultKey, sess, origCookies, cookies, now)

	if readErr != nil {
		return "", &APIError{
			Kind:    ErrUpstreamTransient,
			Code:    "flow_upstream_transient",
			Message: redactSecrets(readErr.Error(), secrets...),
		}
	}
	if len(finalBody) > maxVideoUploadResponseBytes {
		return "", &APIError{
			Kind:    ErrUpstreamTransient,
			Code:    "flow_upstream_transient",
			Message: "video upload finalize response exceeded size limit",
		}
	}
	if finalResp.StatusCode >= 300 && finalResp.StatusCode < 400 {
		return "", &APIError{
			Kind:       ErrUnauthorized,
			StatusCode: finalResp.StatusCode,
			Code:       "flow_unauthorized",
			Message:    "video upload finalize redirected to authentication",
		}
	}
	if finalResp.StatusCode >= 400 {
		return "", classifyHTTPError(finalResp.StatusCode, finalBody, false, secrets...)
	}

	uploaded, err := parseVideoUploadFinalizeResponse(finalBody)
	if err != nil {
		return "", &APIError{
			Kind:    ErrUpstreamTransient,
			Code:    "flow_upstream_transient",
			Message: redactSecrets(err.Error(), secrets...),
		}
	}

	if strings.EqualFold(uploaded.Status, "MEDIA_GENERATION_STATUS_READY") ||
		strings.EqualFold(uploaded.Status, "MEDIA_GENERATION_STATUS_SUCCESSFUL") {
		return uploaded.MediaID, nil
	}

	consecutiveStatusErrors := 0
	for {
		statusPayload, _, pollErr := c.CallRPC(
			ctx,
			accountID,
			baseURL,
			vaultKey,
			httpClient,
			rpcResolveMedia,
			[]any{uploaded.MediaID, nil, []any{1}},
			"/project/"+projectID,
			"",
			secrets...,
		)
		if pollErr != nil {
			if ctx.Err() != nil || isExplicitUpstreamRejection(pollErr) {
				return "", pollErr
			}
			consecutiveStatusErrors++
			if consecutiveStatusErrors >= maxConsecutiveVideoPollErrors {
				return "", pollErr
			}
			if err := sleepWithContext(ctx, pollInterval); err != nil {
				return "", err
			}
			continue
		}
		consecutiveStatusErrors = 0

		statusCode, hasStatus, pubErr := parseFlowMediaStatus(statusPayload)
		if pubErr != "" {
			return "", &APIError{
				Kind:    ErrBadRequest,
				Code:    "flow_bad_request",
				Message: redactSecrets(pubErr, secrets...),
			}
		}
		if hasStatus && statusCode == flowMediaStatusReady {
			return uploaded.MediaID, nil
		}
		if hasStatus && statusCode != flowMediaStatusProcessing {
			return "", &APIError{
				Kind:    ErrBadRequest,
				Code:    "flow_bad_request",
				Message: fmt.Sprintf("uploaded source video processing failed (status=%d)", statusCode),
			}
		}
		if err := sleepWithContext(ctx, pollInterval); err != nil {
			return "", err
		}
	}
}

// GenerateVideo 发送 Flow 视频生成 RPC（YhhmEf/eb1hJf/nprQif/MZZa6b/fZytfe）并轮询 jwpduf/as29s 直至获取视频下载链接。
func (c *rpcClient) GenerateVideo(
	ctx context.Context,
	accountID string,
	baseURL *url.URL,
	vaultKey string,
	httpClient *http.Client,
	projectID string,
	resolved ResolvedVideoRequest,
	captcha CaptchaSolution,
	uploadedMediaIDs []string,
	sourceVideoMediaID string,
	pollInterval time.Duration,
	extraSecrets ...string,
) ([]string, bool, error) {
	secrets := append(slices.Clone(extraSecrets), captcha.Token)
	if pollInterval <= 0 {
		pollInterval = DefaultVideoPollInterval
	}

	rpcID, argument, err := buildVideoGenerationArgument(projectID, resolved, captcha.Token, uploadedMediaIDs, sourceVideoMediaID)
	if err != nil {
		return nil, false, err
	}
	sourcePath := "/project/" + projectID

	payload, sent, err := c.CallRPC(ctx, accountID, baseURL, vaultKey, httpClient, rpcID, argument, sourcePath, captcha.UserAgent, secrets...)
	if err != nil {
		return nil, sent, err
	}

	sub, parseErr := parseVideoSubmissionPayload(payload, projectID)
	if parseErr != nil {
		if pubErr := findPublicErrorCode(payload); pubErr != "" {
			return nil, sent, &APIError{
				Kind:    ErrBadRequest,
				Code:    "flow_bad_request",
				Message: redactSecrets(pubErr, secrets...),
				Sent:    true,
			}
		}
		return nil, sent, &APIError{
			Kind:    ErrUpstreamTransient,
			Code:    "flow_upstream_transient",
			Message: redactSecrets(parseErr.Error(), secrets...),
			Sent:    true,
		}
	}

	if len(sub.DirectURLs) > 0 {
		return sub.DirectURLs, true, nil
	}

	opArgs := make([]any, 0, len(sub.Operations))
	for _, op := range sub.Operations {
		opArgs = append(opArgs, []any{op.OperationID})
	}
	statusArgument := []any{nil, nil, opArgs}
	consecutivePollErrors := 0
	consecutiveResolveErrors := 0

	for {
		if err := sleepWithContext(ctx, pollInterval); err != nil {
			return nil, true, err
		}

		statusPayload, _, pollErr := c.CallRPC(ctx, accountID, baseURL, vaultKey, httpClient, rpcCheckVideoStatus, statusArgument, sourcePath, captcha.UserAgent, secrets...)
		if pollErr != nil {
			if ctx.Err() != nil || isExplicitUpstreamRejection(pollErr) {
				return nil, true, pollErr
			}
			consecutivePollErrors++
			if consecutivePollErrors >= maxConsecutiveVideoPollErrors {
				return nil, true, pollErr
			}
			continue
		}
		consecutivePollErrors = 0

		obs := parseVideoStatusPayload(statusPayload, sub.Operations)
		if obs.FailureCode != "" {
			return nil, true, &APIError{
				Kind:    ErrBadRequest,
				Code:    "flow_bad_request",
				Message: redactSecrets("video generation rejected: "+obs.FailureCode, secrets...),
				Sent:    true,
			}
		}
		if obs.Completed && len(obs.VideoURLs) > 0 {
			return obs.VideoURLs, true, nil
		}
		if obs.ReadyNeedsLookup {
			targetOp := obs.ReadyOp
			if targetOp.OperationID == "" {
				targetOp = sub.Operations[0]
			}
			if targetOp.MediaName == "" {
				targetOp.MediaName = targetOp.OperationID
			}
			resolvePath := "/project/" + projectID + "/edit/" + targetOp.MediaName
			resolvedPayload, _, resolveErr := c.CallRPC(
				ctx,
				accountID,
				baseURL,
				vaultKey,
				httpClient,
				rpcResolveMedia,
				[]any{targetOp.OperationID},
				resolvePath,
				captcha.UserAgent,
				secrets...,
			)
			if resolveErr != nil {
				if ctx.Err() != nil || isExplicitUpstreamRejection(resolveErr) {
					return nil, true, resolveErr
				}
				consecutiveResolveErrors++
				if consecutiveResolveErrors >= maxConsecutiveVideoPollErrors {
					return nil, true, resolveErr
				}
				continue
			}
			if urls := collectVideoURLs(resolvedPayload); len(urls) > 0 {
				return urls, true, nil
			}
			if pubErr := findPublicErrorCode(resolvedPayload); pubErr != "" {
				return nil, true, &APIError{
					Kind:    ErrBadRequest,
					Code:    "flow_bad_request",
					Message: redactSecrets("video generation rejected: "+pubErr, secrets...),
					Sent:    true,
				}
			}
			consecutiveResolveErrors++
			if consecutiveResolveErrors >= maxConsecutiveVideoPollErrors {
				return nil, true, &APIError{
					Kind:    ErrUpstreamTransient,
					Code:    "flow_upstream_transient",
					Message: "video generation completed without downloadable video URL",
					Sent:    true,
				}
			}
			continue
		}
	}
}
