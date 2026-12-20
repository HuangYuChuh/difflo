package mcpclient

import (
	"context"
	"errors"
	"fmt"
	"net"
)

// TokenError 只保留错误分类，不含请求参数、响应原文或上游描述。
type TokenError struct {
	status int
	reason string
}

func (e *TokenError) Error() string {
	if e.status == 0 {
		return "OAuth: " + e.reason
	}
	return fmt.Sprintf("OAuth HTTP %d: %s", e.status, e.reason)
}

func tokenEndpointError(status int, code string) *TokenError {
	switch code {
	case "invalid_request", "invalid_client", "invalid_grant", "unauthorized_client", "unsupported_grant_type", "invalid_scope":
		return &TokenError{status: status, reason: code}
	default:
		return &TokenError{status: status, reason: "token request rejected"}
	}
}

func tokenTransportError(err error) *TokenError {
	var network net.Error
	switch {
	case errors.Is(err, context.Canceled):
		return &TokenError{reason: "request canceled"}
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &network) && network.Timeout():
		return &TokenError{reason: "request timed out"}
	default:
		return &TokenError{reason: "network failure"}
	}
}
