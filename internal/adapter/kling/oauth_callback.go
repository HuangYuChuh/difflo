package kling

import (
	"crypto/subtle"
	"errors"
	"net/http"
	"net/url"
	"strings"
)

const (
	// DefaultOAuthCallbackPath is the local loopback OAuth redirect path used by CLI and web console logins.
	DefaultOAuthCallbackPath = "/oauth/callback"
	// MaxOAuthCallbackBytes caps manual OAuth callback URL submissions.
	MaxOAuthCallbackBytes = 8192
)

// ConstantTimeStateEqual compares two OAuth state values in constant time.
func ConstantTimeStateEqual(expected, got string) bool {
	if expected == "" || got == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(expected), []byte(got)) == 1
}

// ParseManualCallbackQuery validates a manually submitted loopback OAuth callback URL
// against the expected origin and state without logging or exposing the raw URL or code.
func ParseManualCallbackQuery(origin, state, rawCallback string) (string, error) {
	if strings.TrimSpace(origin) == "" || strings.TrimSpace(state) == "" {
		return "", errors.New("oauth session is not waiting for a callback")
	}
	trimmed := strings.TrimSpace(rawCallback)
	if len(trimmed) > MaxOAuthCallbackBytes {
		return "", errors.New("callback URL exceeds maximum length")
	}
	raw, ok := strings.CutPrefix(trimmed, origin+DefaultOAuthCallbackPath+"?")
	if !ok || strings.ContainsAny(raw, "#\r\n") {
		return "", errors.New("callback URL does not match active loopback listener")
	}
	q, err := url.ParseQuery(raw)
	if err != nil || len(q["state"]) != 1 || !ConstantTimeStateEqual(state, q.Get("state")) {
		return "", errors.New("callback URL state does not match active authorization session")
	}
	hasCode := len(q["code"]) == 1 && strings.TrimSpace(q.Get("code")) != "" && !q.Has("error")
	denied := len(q["error"]) == 1 && q.Get("error") == "access_denied" && !q.Has("code")
	if !hasCode && !denied {
		return "", errors.New("callback URL must contain a unique authorization code or access_denied error")
	}
	return raw, nil
}

// SafeLoginFailure maps a Kling login error to an HTTP status, stage label, and
// sanitized message that never exposes raw callback URLs, tokens, verifiers, or user IDs.
func SafeLoginFailure(err error) (int, string, string) {
	var failure *LoginError
	if errors.As(err, &failure) {
		switch failure.Stage {
		case "login_pending":
			return http.StatusConflict, failure.Stage, "another authorization request is already pending for this account"
		case "expired":
			return http.StatusGone, failure.Stage, "authorization session expired"
		case "clock_skew":
			return http.StatusConflict, failure.Stage, "system clock is behind the authorization request timestamp"
		case "callback_mismatch", "superseded":
			return http.StatusConflict, failure.Stage, "authorization callback does not match the active session"
		case "permissions":
			return http.StatusForbidden, failure.Stage, "granted OAuth permissions do not satisfy the requested scope"
		case "denied":
			return http.StatusForbidden, failure.Stage, "authorization was denied"
		case "missing_code":
			return http.StatusBadRequest, failure.Stage, "authorization callback did not include a unique code"
		case "exchange":
			return http.StatusBadGateway, failure.Stage, "OAuth token exchange failed"
		case "who_am_i":
			return http.StatusBadGateway, failure.Stage, "failed to verify account identity and model catalog"
		case "tools_list":
			return http.StatusBadGateway, failure.Stage, "failed to retrieve upstream tool catalog"
		case "query_membership_and_credits":
			return http.StatusBadGateway, failure.Stage, "failed to retrieve membership and credits"
		case "save":
			return http.StatusBadGateway, failure.Stage, "failed to save authorization credentials"
		case "readback":
			return http.StatusBadGateway, failure.Stage, "authorization credentials could not be verified after saving"
		default:
			return http.StatusBadGateway, failure.Stage, "authorization failed at stage " + failure.Stage
		}
	}
	return http.StatusBadGateway, "failed", "authorization failed"
}
