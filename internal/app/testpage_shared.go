package app

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/gateway"
	"github.com/HuangYuChuh/difflo/internal/staging"
)

func persistTestAssets(
	ctx context.Context,
	assetStore staging.AssetStore,
	baseURLFn func() string,
	httpClient *http.Client,
	opts MediaPersistOptions,
	kind domain.MediaKind,
	mediaURLs []string,
) ([]gateway.FlowTestAsset, error) {
	if assetStore == nil {
		return nil, fmt.Errorf("asset store is not configured")
	}
	persister := NewStagingPersisterWithOptions(assetStore, baseURLFn, httpClient, opts)
	persistedURLs, err := persister(ctx, kind, mediaURLs)
	if err != nil {
		return nil, fmt.Errorf("persist generated media: %w", err)
	}

	assets := make([]gateway.FlowTestAsset, 0, len(persistedURLs))
	for _, rawURL := range persistedURLs {
		assetID, ok := localStagedAssetID(rawURL)
		if !ok {
			continue
		}
		statCtx, statCancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		meta, statErr := assetStore.Stat(statCtx, assetID)
		statCancel()
		if statErr != nil {
			return nil, fmt.Errorf("stat saved asset %s: %w", assetID, statErr)
		}
		assets = append(assets, gateway.FlowTestAsset{
			AssetID:   assetID,
			URL:       rawURL,
			MimeType:  meta.MimeType,
			SizeBytes: meta.SizeBytes,
		})
	}
	if len(assets) == 0 {
		return nil, fmt.Errorf("failed to persist any generated media asset")
	}
	return assets, nil
}
