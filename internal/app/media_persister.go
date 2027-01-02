package app

import (
	"context"
	"crypto/x509"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"path"
	"strings"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter/kling"
	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/engine"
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
	KlingBypassProxy       *bool
	KlingExtraMediaDomains []string
	MaxAttempts            int
	Backoff                func(attempt int) time.Duration

	klingLookup   mcpclient.LookupNetIPFunc
	klingBaseDial func(ctx context.Context, network, addr string) (net.Conn, error)
	klingRootCAs  *x509.CertPool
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
) engine.MediaPersister {
	return NewStagingPersisterWithOptions(store, baseURLFn, httpClient, MediaPersistOptions{})
}

// NewStagingPersisterWithOptions 返回可配置瞬态重试策略的媒体持久化函数。
func NewStagingPersisterWithOptions(
	store staging.AssetStore,
	baseURLFn func() string,
	httpClient *http.Client,
	opts MediaPersistOptions,
) engine.MediaPersister {
	if store == nil {
		return nil
	}
	client := httpClient
	if client == nil {
		client = newMediaDownloadHTTPClient()
	}
	klingExtras := kling.NormalizeMediaDomains(opts.KlingExtraMediaDomains)
	klingCN := newKlingMediaClientWithDialer(kling.RegionCN, opts.KlingBypassProxy, klingExtras, opts.klingLookup, opts.klingBaseDial, opts.klingRootCAs)
	klingGlobal := newKlingMediaClientWithDialer(kling.RegionGlobal, opts.KlingBypassProxy, klingExtras, opts.klingLookup, opts.klingBaseDial, opts.klingRootCAs)
	klingSmart := newKlingSmartMediaClient(opts.KlingBypassProxy, klingExtras, opts.klingLookup, opts.klingBaseDial, opts.klingRootCAs)

	return func(ctx context.Context, kind domain.MediaKind, mediaURLs []string) ([]string, error) {
		if ctx == nil {
			ctx = context.Background()
		}
		if len(mediaURLs) == 0 {
			return nil, nil
		}
		jobMeta, _ := engine.PersistJobMetaFromContext(ctx)
		metaProvider := strings.ToLower(strings.TrimSpace(jobMeta.Provider))
		persisted := make([]string, 0, len(mediaURLs))
		for idx, rawURL := range mediaURLs {
			trimmed := strings.TrimSpace(rawURL)
			if trimmed == "" {
				continue
			}
			if id, ok := stagedAssetID(trimmed); ok {
				meta, err := store.Stat(ctx, id)
				if err != nil {
					return nil, fmt.Errorf("media[%d] read staged asset: %w", idx, err)
				}
				if !strings.HasPrefix(meta.MimeType, string(kind)+"/") {
					return nil, fmt.Errorf("media[%d]: expected %s asset, got %s", idx, kind, meta.MimeType)
				}
				persisted = append(persisted, trimmed)
				continue
			}

			download, isKling := selectMediaDownloadClient(
				trimmed,
				metaProvider,
				jobMeta.UpstreamJobID,
				httpClient != nil,
				client,
				klingCN,
				klingGlobal,
				klingSmart,
				klingExtras,
			)
			if isKling && !kling.ValidMediaURL(trimmed) {
				return nil, fmt.Errorf("media[%d]: failed to download Kling work", idx)
			}
			filename, declaredCT, data, err := fetchOrDecodeMediaWithRetry(ctx, download, trimmed, idx, opts)
			if err != nil {
				if isKling {
					return nil, fmt.Errorf("media[%d]: failed to download Kling work", idx)
				}
				return nil, fmt.Errorf("media[%d]: %s", idx, vault.Redact(err.Error()))
			}
			mime, err := staging.DetectMimeType(data)
			if err != nil {
				return nil, fmt.Errorf("media[%d] detect type: %w", idx, err)
			}
			if !strings.HasPrefix(mime, string(kind)+"/") {
				return nil, fmt.Errorf("media[%d]: expected %s asset, got %s", idx, kind, mime)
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

func stagedAssetID(raw string) (string, bool) {
	parsed, err := url.Parse(raw)
	if err != nil {
		return "", false
	}
	id, ok := strings.CutPrefix(parsed.Path, assetURLPathPrefix)
	return id, ok && staging.IsValidAssetID(id)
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
		if errors.Is(err, context.Canceled) || errors.Is(err, mcpclient.ErrBlockedDestinationIP) {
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

func selectMediaDownloadClient(
	rawURL string,
	metaProvider string,
	upstreamJobID string,
	hasCustomClient bool,
	fallback *http.Client,
	klingCN *http.Client,
	klingGlobal *http.Client,
	klingSmart *http.Client,
	klingExtras []string,
) (*http.Client, bool) {
	if strings.HasPrefix(strings.ToLower(rawURL), "data:") {
		return fallback, false
	}
	if metaProvider == kling.ProviderName {
		if hasCustomClient {
			return fallback, true
		}
		switch {
		case strings.HasPrefix(upstreamJobID, string(kling.RegionCN)+":"):
			return klingCN, true
		case strings.HasPrefix(upstreamJobID, string(kling.RegionGlobal)+":"):
			return klingGlobal, true
		default:
			return klingSmart, true
		}
	}
	if metaProvider != "" || hasCustomClient {
		return fallback, false
	}
	if parsed, err := url.Parse(rawURL); err == nil {
		host := parsed.Hostname()
		if kling.MatchesCNDirectMediaHost(host, klingExtras) {
			return klingCN, true
		}
		if kling.MatchesKnownKlingMediaHost(host, klingExtras) {
			return klingGlobal, true
		}
	}
	return fallback, false
}

func refuseMediaRedirect(*http.Request, []*http.Request) error {
	return http.ErrUseLastResponse
}

func newKlingMediaClient(region kling.Region, bypass *bool, extra []string) *http.Client {
	return newKlingMediaClientWithDialer(region, bypass, extra, nil, nil, nil)
}

func newKlingMediaClientWithDialer(
	region kling.Region,
	bypass *bool,
	_ []string,
	lookup mcpclient.LookupNetIPFunc,
	baseDial func(ctx context.Context, network, addr string) (net.Conn, error),
	rootCAs *x509.CertPool,
) *http.Client {
	if region.BypassProxy(bypass) {
		return mcpclient.NewDirectSafeMediaHTTPClientWithDialer(
			defaultMediaDownloadTimeout,
			refuseMediaRedirect,
			lookup,
			baseDial,
			rootCAs,
		)
	}
	return mcpclient.NewSafeMediaHTTPClientWithDialer(
		defaultMediaDownloadTimeout,
		nil,
		refuseMediaRedirect,
		lookup,
		baseDial,
		rootCAs,
	)
}

func shouldBypassKlingSmartProxy(bypass *bool, extra []string, u *url.URL) bool {
	if bypass != nil {
		return *bypass
	}
	return u != nil && kling.MatchesCNDirectMediaHost(u.Hostname(), extra)
}

func newKlingSmartMediaClient(
	bypass *bool,
	extra []string,
	lookup mcpclient.LookupNetIPFunc,
	baseDial func(ctx context.Context, network, addr string) (net.Conn, error),
	rootCAs *x509.CertPool,
) *http.Client {
	if bypass != nil && *bypass {
		return mcpclient.NewDirectSafeMediaHTTPClientWithDialer(
			defaultMediaDownloadTimeout,
			refuseMediaRedirect,
			lookup,
			baseDial,
			rootCAs,
		)
	}
	return mcpclient.NewSafeMediaHTTPClientWithDialer(
		defaultMediaDownloadTimeout,
		func(u *url.URL) bool {
			return shouldBypassKlingSmartProxy(bypass, extra, u)
		},
		refuseMediaRedirect,
		lookup,
		baseDial,
		rootCAs,
	)
}

func newMediaDownloadHTTPClient() *http.Client {
	base, ok := http.DefaultTransport.(*http.Transport)
	if !ok {
		return &http.Client{Timeout: defaultMediaDownloadTimeout}
	}
	tr := base.Clone()
	tr.Proxy = func(req *http.Request) (*url.URL, error) {
		if req != nil && req.URL != nil && shouldBypassMediaDownloadProxy(req.URL.Hostname()) {
			return nil, nil
		}
		return mcpclient.ProxyFromEnvironment(req)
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
