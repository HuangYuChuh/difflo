package app

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"net/url"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter/kling"
	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/mcpclient"
	"github.com/HuangYuChuh/difflo/internal/staging"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

const (
	defaultMediaDownloadTimeout = 45 * time.Second
	defaultMediaRetryAttempts   = 3
	defaultMediaRetryBaseDelay  = 300 * time.Millisecond
	assetURLPathPrefix          = "/v1/media/assets/"
)

// MediaPersistOptions configures transient retry behavior when downloading upstream media.
type MediaPersistOptions struct {
	KlingBypassProxy *bool
	BypassProxyHosts []string
	BypassPrivateIPs bool
	MaxAttempts      int
	Backoff          func(attempt int) time.Duration
}

func defaultMediaPersistOptions() MediaPersistOptions {
	return MediaPersistOptions{
		MaxAttempts: defaultMediaRetryAttempts,
		Backoff:     defaultMediaRetryBackoff,
	}
}

func defaultMediaRetryBackoff(attempt int) time.Duration {
	if attempt <= 0 {
		return 0
	}
	delay := defaultMediaRetryBaseDelay
	for i := 1; i < attempt; i++ {
		delay *= 3
	}
	return delay
}

// NewStagingPersister 返回一个将上游临时链接或 data URI 自动落盘到 staging.AssetStore 的持久化函数。
// baseURLFn 动态解析对外可访问的基础地址（优先 public_base_url，否则使用当前实际监听地址）。
func NewStagingPersister(
	store staging.AssetStore,
	baseURLFn func() string,
	httpClient *http.Client,
) func(ctx context.Context, mediaURLs []string) ([]string, error) {
	return NewStagingPersisterWithOptions(store, baseURLFn, httpClient, MediaPersistOptions{})
}

// NewStagingPersisterWithOptions 返回可配置瞬态重试策略的媒体持久化函数。
func NewStagingPersisterWithOptions(
	store staging.AssetStore,
	baseURLFn func() string,
	httpClient *http.Client,
	opts MediaPersistOptions,
) func(ctx context.Context, mediaURLs []string) ([]string, error) {
	if store == nil {
		return nil
	}
	client := httpClient
	if client == nil {
		client = newMediaDownloadHTTPClientWithOptions(opts)
	}
	klingClient := newKlingMediaClient(opts.KlingBypassProxy)

	return func(ctx context.Context, mediaURLs []string) ([]string, error) {
		if ctx == nil {
			ctx = context.Background()
		}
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

			download := client
			if kling.RegionCN.ValidResultURL(trimmed) {
				download = klingClient
			}
			filename, declaredCT, data, err := fetchOrDecodeMediaWithRetry(ctx, download, trimmed, idx, opts)
			if err != nil {
				if download == klingClient {
					return nil, fmt.Errorf("media[%d]: failed to download Kling work", idx)
				}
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

// 引擎为每次查询和订阅返回独立快照。先更新快照，再从同一组链接构造两个响应字段。
func rewriteLocalAssetURLs(urls []string, baseURLFn func() string) {
	if baseURLFn == nil || len(urls) == 0 {
		return
	}
	base := strings.TrimRight(strings.TrimSpace(baseURLFn()), "/")
	for i, raw := range urls {
		if id, ok := localStagedAssetID(strings.TrimSpace(raw)); ok {
			urls[i] = base + assetURLPathPrefix + id
		}
	}
}

func localStagedAssetID(raw string) (string, bool) {
	if id, ok := strings.CutPrefix(raw, assetURLPathPrefix); ok {
		return id, staging.IsValidAssetID(id)
	}
	// 旧版的本机作品地址只带根路径。外站、代理子路径和带参数的链接保留原样。
	if !strings.Contains(raw, assetURLPathPrefix) || strings.ContainsAny(raw, "?#") {
		return "", false
	}
	parsed, err := url.Parse(raw)
	if err != nil || parsed.User != nil || parsed.RawPath != "" {
		return "", false
	}
	if (parsed.Scheme != "http" && parsed.Scheme != "https") || !config.IsLoopbackAddr(parsed.Host) {
		return "", false
	}
	id, ok := strings.CutPrefix(parsed.Path, assetURLPathPrefix)
	return id, ok && staging.IsValidAssetID(id)
}

type retryableMediaError struct {
	err error
}

func (e *retryableMediaError) Error() string { return e.err.Error() }
func (e *retryableMediaError) Unwrap() error { return e.err }

func fetchOrDecodeMedia(
	ctx context.Context,
	client *http.Client,
	rawURL string,
	idx int,
) (filename string, contentType string, data []byte, err error) {
	return fetchOrDecodeMediaWithRetry(ctx, client, rawURL, idx, defaultMediaPersistOptions())
}

func fetchOrDecodeMediaWithRetry(
	ctx context.Context,
	client *http.Client,
	rawURL string,
	idx int,
	opts MediaPersistOptions,
) (filename string, contentType string, data []byte, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if strings.HasPrefix(strings.ToLower(rawURL), "data:") {
		return decodeDataURI(rawURL, idx)
	}

	maxAttempts := opts.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = defaultMediaRetryAttempts
	}
	backoff := opts.Backoff
	if backoff == nil {
		backoff = defaultMediaRetryBackoff
	}

	for attempt := 1; attempt <= maxAttempts; attempt++ {
		name, ct, body, fetchErr := fetchMediaOnce(ctx, client, rawURL, idx)
		if fetchErr == nil {
			return name, ct, body, nil
		}

		var retryErr *retryableMediaError
		if !errors.As(fetchErr, &retryErr) || attempt == maxAttempts {
			if errors.As(fetchErr, &retryErr) {
				return "", "", nil, retryErr.err
			}
			return "", "", nil, fetchErr
		}

		if delay := backoff(attempt); delay > 0 {
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return "", "", nil, ctx.Err()
			case <-timer.C:
			}
		}
	}

	return "", "", nil, fmt.Errorf("upstream download failed after %d attempts", maxAttempts)
}

func fetchMediaOnce(
	ctx context.Context,
	client *http.Client,
	rawURL string,
	idx int,
) (filename string, contentType string, data []byte, err error) {
	if ctx.Err() != nil {
		return "", "", nil, ctx.Err()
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
		if ctx.Err() != nil {
			return "", "", nil, ctx.Err()
		}
		if errors.Is(err, context.Canceled) {
			return "", "", nil, err
		}
		return "", "", nil, &retryableMediaError{err: err}
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		statusErr := fmt.Errorf("upstream download returned HTTP %d", resp.StatusCode)
		if isTransientHTTPStatus(resp.StatusCode) {
			return "", "", nil, &retryableMediaError{err: statusErr}
		}
		return "", "", nil, statusErr
	}

	if resp.ContentLength > staging.MaxVideoBytes {
		return "", "", nil, staging.ErrAssetTooLarge
	}

	limited := io.LimitReader(resp.Body, staging.MaxVideoBytes+1)
	body, err := io.ReadAll(limited)
	if err != nil {
		if ctx.Err() != nil {
			return "", "", nil, ctx.Err()
		}
		if errors.Is(err, context.Canceled) {
			return "", "", nil, err
		}
		return "", "", nil, &retryableMediaError{err: err}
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

func isTransientHTTPStatus(code int) bool {
	switch code {
	case http.StatusNotFound,
		http.StatusRequestTimeout,
		http.StatusTooManyRequests,
		http.StatusInternalServerError,
		http.StatusBadGateway,
		http.StatusServiceUnavailable,
		http.StatusGatewayTimeout:
		return true
	default:
		return false
	}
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

func newKlingMediaClient(bypass *bool) *http.Client {
	direct := bypass == nil || *bypass
	return mcpclient.NewSafeMediaHTTPClient(defaultMediaDownloadTimeout,
		func(*url.URL) bool { return direct },
		func(req *http.Request, via []*http.Request) error {
			if len(via) >= 5 || !kling.RegionCN.ValidResultURL(req.URL.String()) {
				return errors.New("kling: refused media redirect")
			}
			req.Header.Del("Referer")
			return nil
		})
}

func newMediaDownloadHTTPClient() *http.Client {
	return newMediaDownloadHTTPClientWithOptions(MediaPersistOptions{})
}

func newMediaDownloadHTTPClientWithOptions(opts MediaPersistOptions) *http.Client {
	base, ok := http.DefaultTransport.(*http.Transport)
	if !ok {
		return &http.Client{Timeout: defaultMediaDownloadTimeout}
	}
	hostSet := make([]string, 0, len(opts.BypassProxyHosts))
	for _, h := range opts.BypassProxyHosts {
		if clean := strings.ToLower(strings.TrimSpace(h)); clean != "" && !slices.Contains(hostSet, clean) {
			hostSet = append(hostSet, clean)
		}
	}
	bypassPrivate := opts.BypassPrivateIPs

	tr := base.Clone()
	tr.Proxy = func(req *http.Request) (*url.URL, error) {
		if req != nil && req.URL != nil {
			host := strings.ToLower(strings.TrimSpace(req.URL.Hostname()))
			if shouldBypassMediaDownloadProxy(host) || slices.Contains(hostSet, host) {
				return nil, nil
			}
			if bypassPrivate {
				if ip, err := netip.ParseAddr(host); err == nil {
					unmapped := ip.Unmap()
					if unmapped.IsLoopback() || unmapped.IsPrivate() || unmapped.IsLinkLocalUnicast() {
						return nil, nil
					}
				}
			}
		}
		return http.ProxyFromEnvironment(req)
	}
	return &http.Client{
		Timeout:   defaultMediaDownloadTimeout,
		Transport: tr,
	}
}

func shouldBypassMediaDownloadProxy(host string) bool {
	h := strings.ToLower(strings.TrimSpace(host))
	return h == "libtv-res.liblib.art" ||
		h == "mcp.liblib.tv" ||
		strings.HasSuffix(h, ".liblib.art") ||
		strings.HasSuffix(h, ".liblib.tv") ||
		strings.HasSuffix(h, ".byteimg.com")
}
