package libtv

import (
	"net/http"
	"time"

	"github.com/HuangYuChuh/difflo/internal/mcpclient"
)

// NewHTTPClient 构造适用于 LibTV 官方端点的 HTTP 客户端；bypassProxy 为 true 时跳过系统代理直连。
func NewHTTPClient(timeout time.Duration, bypassProxy bool) *http.Client {
	return mcpclient.NewHTTPClient(timeout, bypassProxy)
}

func newDefaultHTTPClient(timeout time.Duration) *http.Client {
	return mcpclient.NewHTTPClient(timeout, true)
}

func isDarwinSecTrustSandboxError(err error) bool {
	return mcpclient.IsDarwinSecTrustSandboxError(err)
}
