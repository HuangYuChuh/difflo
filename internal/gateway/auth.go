package gateway

import (
	"crypto/sha256"
	"crypto/subtle"
	"net/http"
	"strings"
)

// WithAPIToken enables HTTP Bearer token authentication on all gateway routes
// except GET /healthz when token is non-empty.
func WithAPIToken(token string) Option {
	return func(s *Server) {
		s.apiToken = strings.TrimSpace(token)
	}
}

// HasAPIToken reports whether Bearer token protection is active on the server.
func (s *Server) HasAPIToken() bool {
	return s != nil && s.apiToken != ""
}

func (s *Server) wrapAuth(next http.Handler) http.Handler {
	if s == nil || s.apiToken == "" {
		return next
	}
	expected := s.apiToken
	expectedHash := sha256.Sum256([]byte(expected))

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/healthz" {
			next.ServeHTTP(w, r)
			return
		}
		if !matchBearerToken(r.Header.Values("Authorization"), expected, expectedHash) {
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeAPIError(w, http.StatusUnauthorized, "unauthorized", "missing or invalid bearer token")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func matchBearerToken(headers []string, expected string, expectedHash [sha256.Size]byte) bool {
	if len(headers) != 1 {
		return false
	}
	raw := strings.TrimSpace(headers[0])
	scheme, credential, ok := strings.Cut(raw, " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") {
		return false
	}
	credential = strings.TrimSpace(credential)
	if credential == "" {
		return false
	}
	gotHash := sha256.Sum256([]byte(credential))
	if subtle.ConstantTimeCompare(gotHash[:], expectedHash[:]) != 1 {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(credential), []byte(expected)) == 1
}
