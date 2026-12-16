package app

import (
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"strings"
	"time"

	"github.com/HuangYuChuh/difflo/internal/staging"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

const (
	defaultMediaDownloadTimeout = 45 * time.Second
	assetURLPathPrefix          = "/v1/media/assets/"
)

// NewStagingPersister 返回一个将上游临时链接或 data URI 自动落盘到 staging.AssetStore 的持久化函数。
// baseURLFn 动态解析对外可访问的基础地址（优先 public_base_url，否则使用当前实际监听地址）。
func NewStagingPersister(
	store staging.AssetStore,
	baseURLFn func() string,
	httpClient *http.Client,
) func(ctx context.Context, mediaURLs []string) ([]string, error) {
	if store == nil {
		return nil
	}
	client := httpClient
	if client == nil {
		client = &http.Client{Timeout: defaultMediaDownloadTimeout}
	}

	return func(ctx context.Context, mediaURLs []string) ([]string, error) {
		if len(mediaURLs) == 0 {
			return nil, nil
		}
		persisted := make([]string, 0, len(mediaURLs))
		for idx, rawURL := range mediaURLs {
			trimmed := strings.TrimSpace(rawURL)
			if trimmed == "" {
				continue
			}
			if isAlreadyStagedAssetURL(trimmed) {
				persisted = append(persisted, trimmed)
				continue
			}

			filename, declaredCT, data, err := fetchOrDecodeMedia(ctx, client, trimmed, idx)
			if err != nil {
				return nil, fmt.Errorf("media[%d]: %s", idx, vault.Redact(err.Error()))
			}
			meta, err := store.Save(ctx, filename, declaredCT, data)
			if err != nil {
				return nil, fmt.Errorf("media[%d] save to staging: %w", idx, err)
			}

			base := ""
			if baseURLFn != nil {
				base = strings.TrimRight(strings.TrimSpace(baseURLFn()), "/")
			}
			persisted = append(persisted, base+assetURLPathPrefix+meta.AssetID)
		}
		return persisted, nil
	}
}

func isAlreadyStagedAssetURL(raw string) bool {
	if strings.HasPrefix(raw, assetURLPathPrefix) {
		id := strings.TrimPrefix(raw, assetURLPathPrefix)
		return staging.IsValidAssetID(id)
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		return false
	}
	if strings.HasPrefix(parsed.Path, assetURLPathPrefix) {
		id := strings.TrimPrefix(parsed.Path, assetURLPathPrefix)
		return staging.IsValidAssetID(id)
	}
	return false
}

func fetchOrDecodeMedia(
	ctx context.Context,
	client *http.Client,
	rawURL string,
	idx int,
) (filename string, contentType string, data []byte, err error) {
	if strings.HasPrefix(strings.ToLower(rawURL), "data:") {
		return decodeDataURI(rawURL, idx)
	}

	parsed, err := url.Parse(rawURL)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return "", "", nil, fmt.Errorf("unsupported media url scheme")
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return "", "", nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return "", "", nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return "", "", nil, fmt.Errorf("upstream download returned HTTP %d", resp.StatusCode)
	}

	limited := io.LimitReader(resp.Body, staging.MaxVideoBytes+1)
	body, err := io.ReadAll(limited)
	if err != nil {
		return "", "", nil, err
	}
	if int64(len(body)) > staging.MaxVideoBytes {
		return "", "", nil, staging.ErrAssetTooLarge
	}

	name := path.Base(parsed.Path)
	if name == "" || name == "." || name == "/" {
		name = fmt.Sprintf("output_%d", idx)
	}
	return name, resp.Header.Get("Content-Type"), body, nil
}

func decodeDataURI(raw string, idx int) (string, string, []byte, error) {
	comma := strings.IndexByte(raw, ',')
	if comma < 0 {
		return "", "", nil, fmt.Errorf("malformed data URI")
	}
	header := raw[len("data:"):comma]
	payload := raw[comma+1:]
	if !strings.Contains(strings.ToLower(header), ";base64") {
		return "", "", nil, fmt.Errorf("data URI must be base64 encoded")
	}
	mimeType := strings.TrimSpace(strings.Split(header, ";")[0])
	decoded, err := base64.StdEncoding.DecodeString(strings.TrimSpace(payload))
	if err != nil {
		return "", "", nil, fmt.Errorf("decode data URI base64: %w", err)
	}
	return fmt.Sprintf("output_%d", idx), mimeType, decoded, nil
}
