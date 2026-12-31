package flow

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/staging"
)

type redactedPreCommitError struct {
	msg    string
	causes []error
}

func (e *redactedPreCommitError) Error() string {
	return e.msg
}

func (e *redactedPreCommitError) Unwrap() []error {
	return e.causes
}

func wrapPreCommitRejectError(err error, secrets ...string) error {
	if err == nil {
		return nil
	}
	causes := []error{adapter.ErrSubmitRejectedBeforeCommit}
	var apiErr *APIError
	if errors.As(err, &apiErr) && apiErr != nil {
		causes = append(causes, &APIError{
			Kind:       apiErr.Kind,
			StatusCode: apiErr.StatusCode,
			Code:       apiErr.Code,
			Message:    redactSecrets(apiErr.Message, secrets...),
			Sent:       apiErr.Sent,
		})
	}
	for _, sentinel := range []error{
		adapter.ErrInvalidSpec,
		adapter.ErrCandidateIneligible,
		ErrCaptchaFailed,
		ErrInvalidParameter,
		ErrRateLimited,
		ErrUnauthorized,
		ErrSessionMissing,
		ErrSessionInvalid,
		ErrSessionExpired,
		ErrInsufficientQuota,
		ErrBadRequest,
		ErrUpstreamTransient,
		context.Canceled,
		context.DeadlineExceeded,
		staging.ErrInvalidAssetID,
		staging.ErrAssetNotFound,
		staging.ErrEmptyAsset,
		staging.ErrUnsupportedFormat,
		staging.ErrAssetTooLarge,
	} {
		if errors.Is(err, sentinel) {
			causes = append(causes, sentinel)
		}
	}
	cleanMsg := redactSecrets(err.Error(), secrets...)
	return &redactedPreCommitError{
		msg:    adapter.ErrSubmitRejectedBeforeCommit.Error() + ": " + cleanMsg,
		causes: causes,
	}
}

func normalizeMimeAlias(raw string) string {
	lower := strings.ToLower(strings.TrimSpace(raw))
	if lower == "image/jpg" {
		return staging.MimeJPEG
	}
	return lower
}

func (a *Adapter) inspectReferenceMimes(ctx context.Context, referenceIDs []string) ([]string, error) {
	if len(referenceIDs) == 0 {
		return nil, nil
	}
	for idx, rawID := range referenceIDs {
		if strings.TrimSpace(rawID) == "" {
			return nil, fmt.Errorf("%w: reference_ids[%d] must not be empty", ErrInvalidParameter, idx)
		}
	}
	if a.assets == nil {
		return nil, fmt.Errorf("%w: asset store is not configured for reference media", ErrInvalidParameter)
	}

	mimeByID := make(map[string]string, len(referenceIDs))
	refMimes := make([]string, 0, len(referenceIDs))
	for idx, rawID := range referenceIDs {
		trimmed := strings.TrimSpace(rawID)
		if cachedMime, exists := mimeByID[trimmed]; exists {
			refMimes = append(refMimes, cachedMime)
			continue
		}

		statMeta, statErr := a.assets.Stat(ctx, trimmed)
		if statErr != nil {
			if errors.Is(statErr, context.Canceled) || errors.Is(statErr, context.DeadlineExceeded) {
				return nil, statErr
			}
			return nil, fmt.Errorf("%w: %w", ErrInvalidParameter, statErr)
		}
		if statMeta.SizeBytes <= 0 {
			return nil, fmt.Errorf("%w: reference_ids[%d] (%s): %w", ErrInvalidParameter, idx, trimmed, staging.ErrEmptyAsset)
		}
		if statMeta.SizeBytes > staging.MaxVideoBytes {
			return nil, fmt.Errorf(
				"%w: %w: reference_ids[%d] (%s) size %d exceeds limit %d",
				ErrInvalidParameter, staging.ErrAssetTooLarge, idx, trimmed, statMeta.SizeBytes, staging.MaxVideoBytes,
			)
		}

		loaded, err := a.assets.Load(ctx, trimmed)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return nil, err
			}
			return nil, fmt.Errorf("%w: %w", ErrInvalidParameter, err)
		}

		detectedMime, detectErr := staging.DetectMimeType(loaded.Data)
		if detectErr != nil {
			return nil, fmt.Errorf("%w: reference_ids[%d] (%s): %w", ErrInvalidParameter, idx, trimmed, detectErr)
		}
		if declared := normalizeMimeAlias(loaded.Meta.MimeType); declared != "" && declared != detectedMime {
			return nil, fmt.Errorf(
				"%w: %w: reference_ids[%d] (%s) mime %q does not match detected format %q",
				ErrInvalidParameter, staging.ErrUnsupportedFormat, idx, trimmed, loaded.Meta.MimeType, detectedMime,
			)
		}
		maxBytes, allowed := staging.MaxBytesForMime(detectedMime)
		if !allowed {
			return nil, fmt.Errorf("%w: %w: %s", ErrInvalidParameter, staging.ErrUnsupportedFormat, detectedMime)
		}
		if int64(len(loaded.Data)) > maxBytes {
			return nil, fmt.Errorf(
				"%w: %w: reference_ids[%d] (%s) size %d exceeds limit %d",
				ErrInvalidParameter, staging.ErrAssetTooLarge, idx, trimmed, len(loaded.Data), maxBytes,
			)
		}

		mimeByID[trimmed] = detectedMime
		refMimes = append(refMimes, detectedMime)
	}
	return refMimes, nil
}

func isStagingValidationError(err error) bool {
	return errors.Is(err, staging.ErrInvalidAssetID) ||
		errors.Is(err, staging.ErrAssetNotFound) ||
		errors.Is(err, staging.ErrEmptyAsset) ||
		errors.Is(err, staging.ErrUnsupportedFormat) ||
		errors.Is(err, staging.ErrAssetTooLarge)
}

func (a *Adapter) resolveImageWithAssets(ctx context.Context, spec domain.JobSpec) (ResolvedImageRequest, error) {
	refMimes, err := a.inspectReferenceMimes(ctx, spec.ReferenceIDs)
	if err != nil {
		return ResolvedImageRequest{}, err
	}
	return ResolveImageModelWithRefs(spec, refMimes)
}

func (a *Adapter) resolveVideoWithAssets(ctx context.Context, spec domain.JobSpec) (ResolvedVideoRequest, error) {
	refMimes, err := a.inspectReferenceMimes(ctx, spec.ReferenceIDs)
	if err != nil {
		return ResolvedVideoRequest{}, err
	}
	return ResolveVideoModel(spec, refMimes)
}

func (a *Adapter) uploadReferenceImages(
	ctx context.Context,
	accountID string,
	acc accountRuntime,
	projectID string,
	assetIDs []string,
	allSecrets *[]string,
) ([]string, error) {
	if len(assetIDs) == 0 {
		return nil, nil
	}
	if a.assets == nil {
		return nil, fmt.Errorf("%w: asset store is not configured", ErrInvalidParameter)
	}

	uploadedByAsset := make(map[string]string, len(assetIDs))
	uploadedMediaIDs := make([]string, 0, len(assetIDs))
	for _, assetID := range assetIDs {
		if cachedMediaID, exists := uploadedByAsset[assetID]; exists {
			uploadedMediaIDs = append(uploadedMediaIDs, cachedMediaID)
			continue
		}
		assetData, loadErr := a.assets.Load(ctx, assetID)
		if loadErr != nil {
			if isStagingValidationError(loadErr) {
				return nil, fmt.Errorf("%w: %w", ErrInvalidParameter, loadErr)
			}
			return nil, loadErr
		}
		upSol, capErr := a.captcha.Solve(ctx, CaptchaRequest{
			WebsiteURL: DefaultBaseURL + "/project/" + projectID,
			WebsiteKey: DefaultRecaptchaSiteKey,
			PageAction: UploadImageAction,
			HTTPClient: acc.captchaClient,
		})
		if capErr != nil {
			return nil, capErr
		}
		if upSol.Token != "" {
			*allSecrets = append(*allSecrets, upSol.Token)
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
			*allSecrets...,
		)
		if upErr != nil {
			return nil, upErr
		}
		uploadedByAsset[assetID] = mediaID
		uploadedMediaIDs = append(uploadedMediaIDs, mediaID)
	}
	return uploadedMediaIDs, nil
}
