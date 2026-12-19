package mcpclient

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net/http"
	"testing"
)

func TestTokenEndpointErrorsUseOnlyStandardReasons(t *testing.T) {
	for _, code := range []string{"invalid_grant", "invalid_client", "invalid_request", "invalid_scope", "unauthorized_client", "unsupported_grant_type"} {
		if got := tokenEndpointError(http.StatusBadRequest, code).Error(); got != "OAuth HTTP 400: "+code {
			t.Fatalf("不能识别标准错误 %s", code)
		}
	}
	for _, code := range []string{rand.Text(), "invalid_grant " + rand.Text(), ""} {
		if tokenEndpointError(http.StatusUnauthorized, code).Error() != "OAuth HTTP 401: token request rejected" {
			t.Fatal("未知错误不得写入诊断信息")
		}
	}
}

func TestTokenTransportErrorsOmitOriginalText(t *testing.T) {
	for err, want := range map[error]string{
		context.Canceled:         "OAuth: request canceled",
		context.DeadlineExceeded: "OAuth: request timed out",
		errors.New(rand.Text()):  "OAuth: network failure",
	} {
		if tokenTransportError(fmt.Errorf("%s: %w", rand.Text(), err)).Error() != want {
			t.Fatal("网络错误应只保留取消、超时或连接失败的分类")
		}
	}
}
