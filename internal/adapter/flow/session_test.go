package flow

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/vault"
)

func testFlowHTML(email string) string {
	return `<!doctype html><html><head></head><body><script>window.WIZ_global_data = {"cfb2h":"boq_labs-ai-sandbox-frontend_20260401.01_p0","oPEP7c":"` + email + `"};</script></body></html>`
}

func TestParseCookiesFormatsAndNormalization(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 4, 15, 12, 0, 0, 0, time.UTC)
	future := float64(now.Add(24 * time.Hour).Unix())

	t.Run("json_array_with_partitioned_and_normalization", func(t *testing.T) {
		raw := "\uFEFF" + `[
			{
				"name": "__Secure-OSID",
				"value": "osid-val-123",
				"domain": "flow.google.com",
				"hostOnly": true,
				"path": "/",
				"secure": false,
				"httpOnly": true,
				"sameSite": "no_restriction",
				"expirationDate": 1800000000.75
			},
			{
				"name": "SID",
				"value": "sid-val-456",
				"domain": ".google.com",
				"path": "/",
				"secure": false,
				"sameSite": "no_restriction",
				"expires": 1800000000
			},
			{
				"name": "__Host-token",
				"value": "host-val-789",
				"domain": ".flow.google.com",
				"hostOnly": false,
				"path": "/sub",
				"secure": false,
				"sameSite": "lax"
			},
			{
				"name": "CHIPS_SKIP",
				"value": "partitioned-val",
				"domain": "flow.google.com",
				"partitionKey": {"topLevelSite": "https://flow.google.com"}
			},
			{
				"name": "CHIPS_FLAG",
				"value": "partitioned-flag",
				"domain": "flow.google.com",
				"partitioned": true
			},
			{
				"name": "CHIPS_OPAQUE",
				"value": "partitioned-opaque",
				"domain": "flow.google.com",
				"partitionKeyOpaque": true
			},
			{
				"name": "FROM_URL",
				"value": "url-val",
				"url": "https://flow.google.com/projects"
			}
		]`

		cookies, err := ParseCookies(raw)
		if err != nil {
			t.Fatalf("ParseCookies failed: %v", err)
		}
		if len(cookies) != 4 {
			t.Fatalf("expected 4 non-partitioned cookies, got %d: %+v", len(cookies), cookies)
		}

		byName := make(map[string]StoredCookie, len(cookies))
		for _, c := range cookies {
			byName[c.Name] = c
		}

		osid := byName["__Secure-OSID"]
		if !osid.Secure || osid.SameSite != "None" || osid.Expires != 1800000000 || !osid.HostOnly {
			t.Fatalf("unexpected __Secure-OSID normalization: %+v", osid)
		}
		sid := byName["SID"]
		if sid.Secure || sid.SameSite != "" || sid.HostOnly {
			t.Fatalf("expected insecure SameSite=None stripped on SID, got %+v", sid)
		}
		hostCookie := byName["__Host-token"]
		if !hostCookie.Secure || !hostCookie.HostOnly || hostCookie.Path != "/" || hostCookie.Domain != "flow.google.com" || hostCookie.SameSite != "Lax" {
			t.Fatalf("unexpected __Host- normalization: %+v", hostCookie)
		}
		urlCookie := byName["FROM_URL"]
		if urlCookie.Domain != "flow.google.com" || !urlCookie.HostOnly || !urlCookie.Secure || urlCookie.Path != "/projects" {
			t.Fatalf("unexpected url-derived cookie: %+v", urlCookie)
		}
		if err := ValidateRequiredCookies(cookies, now); err != nil {
			t.Fatalf("ValidateRequiredCookies failed: %v", err)
		}
	})

	t.Run("playwright_cookies_object", func(t *testing.T) {
		raw := `{"cookies":[
			{"name":"__Secure-OSID","value":"pw-osid","domain":"flow.google.com","path":"/","secure":true,"expires":-1},
			{"name":"__Secure-1PSID","value":"pw-1psid","domain":".google.com","path":"/","secure":true,"expires":` + strconv.FormatInt(int64(future), 10) + `}
		]}`
		cookies, err := ParseCookies(raw)
		if err != nil {
			t.Fatalf("ParseCookies playwright object failed: %v", err)
		}
		if len(cookies) != 2 {
			t.Fatalf("expected 2 cookies, got %d", len(cookies))
		}
		if cookies[0].Expires != 0 {
			t.Fatalf("expected -1 session cookie normalized to 0, got %d", cookies[0].Expires)
		}
		if err := ValidateRequiredCookies(cookies, now); err != nil {
			t.Fatalf("ValidateRequiredCookies failed: %v", err)
		}
	})

	t.Run("single_cookie_json_object", func(t *testing.T) {
		raw := `{"name":"__Secure-OSID","value":"single-val","domain":"flow.google.com","secure":true}`
		cookies, err := ParseCookies(raw)
		if err != nil {
			t.Fatalf("ParseCookies single object failed: %v", err)
		}
		if len(cookies) != 1 || cookies[0].Name != "__Secure-OSID" || cookies[0].Value != "single-val" {
			t.Fatalf("unexpected single cookie: %+v", cookies)
		}
	})

	t.Run("flat_json_object", func(t *testing.T) {
		raw := `{"__Secure-OSID":"flat-osid","SID":"flat-sid"}`
		cookies, err := ParseCookies(raw)
		if err != nil {
			t.Fatalf("ParseCookies flat object failed: %v", err)
		}
		if len(cookies) != 2 {
			t.Fatalf("expected 2 cookies, got %d", len(cookies))
		}
		if err := ValidateRequiredCookies(cookies, now); err != nil {
			t.Fatalf("ValidateRequiredCookies failed: %v", err)
		}
	})

	t.Run("cookie_header_string_and_multiline_with_set_cookie_attrs", func(t *testing.T) {
		raw := "Cookie: __Secure-OSID=hdr-osid; Path=/; Secure; HttpOnly; SameSite=None\r\n" +
			"SID=hdr-sid; Domain=.google.com; Max-Age=3600; Priority=High; Partitioned\n"
		cookies, err := ParseCookies(raw)
		if err != nil {
			t.Fatalf("ParseCookies header string failed: %v", err)
		}
		if len(cookies) != 2 {
			t.Fatalf("expected 2 cookies, got %d: %+v", len(cookies), cookies)
		}
		byName := map[string]StoredCookie{}
		for _, c := range cookies {
			byName[c.Name] = c
		}
		if byName["SID"].Domain != ".google.com" || byName["SID"].HostOnly {
			t.Fatalf("expected SID scoped to .google.com, got %+v", byName["SID"])
		}
		if byName["__Secure-OSID"].Domain != "flow.google.com" || !byName["__Secure-OSID"].HostOnly || !byName["__Secure-OSID"].Secure {
			t.Fatalf("expected __Secure-OSID scoped to flow.google.com, got %+v", byName["__Secure-OSID"])
		}
		if err := ValidateRequiredCookies(cookies, now); err != nil {
			t.Fatalf("ValidateRequiredCookies failed: %v", err)
		}
	})

	t.Run("invalid_inputs_and_no_secret_echo", func(t *testing.T) {
		secret := "SecretMalformedCookieVal998877"
		for _, tc := range []struct {
			name    string
			raw     string
			wantErr error
		}{
			{name: "empty", raw: "   \r\n ", wantErr: ErrEmptyCookies},
			{name: "bad_json_array", raw: `[{"name":"SID","value":"` + secret + `"`, wantErr: ErrInvalidCookieFormat},
			{name: "bad_json_obj", raw: `{"SID":"` + secret + `"`, wantErr: ErrInvalidCookieFormat},
			{name: "bad_flat_non_string", raw: `{"SID":12345}`, wantErr: ErrInvalidCookieFormat},
			{name: "control_char_in_value", raw: "__Secure-OSID=abc\x00" + secret, wantErr: ErrInvalidCookieFormat},
			{name: "missing_equals", raw: "not_a_valid_cookie_" + secret, wantErr: ErrInvalidCookieFormat},
		} {
			_, err := ParseCookies(tc.raw)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("%s: expected %v, got %v", tc.name, tc.wantErr, err)
			}
			if strings.Contains(err.Error(), secret) {
				t.Fatalf("%s: error leaked raw cookie input: %v", tc.name, err)
			}
		}
	})
}

func TestCookieHeaderMatchingAndRequiredValidation(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 4, 15, 12, 0, 0, 0, time.UTC)

	cookies := []StoredCookie{
		{Name: "ROOT", Value: "r1", Domain: ".google.com", Path: "/", Secure: true},
		{Name: "PROJ", Value: "p1", Domain: "flow.google.com", HostOnly: true, Path: "/projects", Secure: true},
		{Name: "EXPIRED", Value: "e1", Domain: "flow.google.com", HostOnly: true, Path: "/", Secure: true, Expires: now.Add(-1 * time.Second).Unix()},
		{Name: "OTHER_HOST", Value: "o1", Domain: "accounts.google.com", HostOnly: true, Path: "/", Secure: true},
		{Name: "BAD_PATH_PREFIX", Value: "b1", Domain: "flow.google.com", HostOnly: true, Path: "/proj", Secure: true},
		{Name: "EMPTY_VAL", Value: "", Domain: "flow.google.com", HostOnly: true, Path: "/", Secure: true},
	}

	hdr := CookieHeaderForURL(cookies, "https://flow.google.com/projects/list", now)
	if hdr != "PROJ=p1; ROOT=r1" {
		t.Fatalf("unexpected Cookie header: %q", hdr)
	}

	if httpHdr := CookieHeaderForURL(cookies, "http://flow.google.com/projects", now); httpHdr != "" {
		t.Fatalf("expected Secure cookies excluded for http URL, got %q", httpHdr)
	}

	missingOSID := []StoredCookie{
		{Name: "SID", Value: "sid-1", Domain: ".google.com", Path: "/"},
	}
	err := ValidateRequiredCookies(missingOSID, now)
	if !errors.Is(err, ErrMissingRequiredCookies) || !strings.Contains(err.Error(), "__Secure-OSID") {
		t.Fatalf("expected missing __Secure-OSID error, got %v", err)
	}

	missingGoogle := []StoredCookie{
		{Name: "__Secure-OSID", Value: "osid-1", Domain: "flow.google.com", HostOnly: true, Path: "/", Secure: true},
	}
	err = ValidateRequiredCookies(missingGoogle, now)
	if !errors.Is(err, ErrMissingRequiredCookies) || !strings.Contains(err.Error(), "SID") {
		t.Fatalf("expected missing Google account cookie error, got %v", err)
	}

	expiredOSID := []StoredCookie{
		{Name: "__Secure-OSID", Value: "osid-1", Domain: "flow.google.com", HostOnly: true, Path: "/", Secure: true, Expires: now.Add(-time.Minute).Unix()},
		{Name: "SID", Value: "sid-1", Domain: ".google.com", Path: "/"},
	}
	if err := ValidateRequiredCookies(expiredOSID, now); !errors.Is(err, ErrMissingRequiredCookies) {
		t.Fatalf("expected expired __Secure-OSID rejected, got %v", err)
	}
}

func TestValidatorEndToEndScenarios(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 4, 15, 12, 0, 0, 0, time.UTC)

	t.Run("happy_path_json_and_set_cookie_rotation", func(t *testing.T) {
		var seenCookie, seenReferer string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/projects" {
				http.SetCookie(w, &http.Cookie{
					Name:     "__Secure-OSID",
					Value:    "rotated-osid-999",
					Path:     "/",
					Secure:   true,
					HttpOnly: true,
					MaxAge:   7200,
				})
				http.Redirect(w, r, "/projects/home", http.StatusFound)
				return
			}
			seenCookie = r.Header.Get("Cookie")
			seenReferer = r.Header.Get("Referer")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(testFlowHTML("Creator.User@Example.COM")))
		}))
		defer srv.Close()

		v := &Validator{
			BaseURL:    srv.URL,
			HTTPClient: srv.Client(),
			Now:        func() time.Time { return now },
		}
		rawJSON := `[
			{"name":"__Secure-OSID","value":"initial-osid-111","domain":"flow.google.com","hostOnly":true,"path":"/","secure":true},
			{"name":"SID","value":"sid-222","domain":".google.com","path":"/","secure":true}
		]`
		res, err := v.ValidateSession(context.Background(), rawJSON)
		if err != nil {
			t.Fatalf("ValidateSession failed: %v", err)
		}
		if res.Email != "creator.user@example.com" {
			t.Fatalf("expected canonical email, got %q", res.Email)
		}
		if !strings.Contains(seenCookie, "__Secure-OSID=rotated-osid-999") || !strings.Contains(seenCookie, "SID=sid-222") {
			t.Fatalf("expected rotated cookie forwarded on same-host redirect, got %q", seenCookie)
		}
		if seenReferer != srv.URL+"/" {
			t.Fatalf("expected Referer %q, got %q", srv.URL+"/", seenReferer)
		}
		var foundRotated bool
		for _, c := range res.Cookies {
			if c.Name == "__Secure-OSID" && c.Value == "rotated-osid-999" {
				foundRotated = true
			}
		}
		if !foundRotated {
			t.Fatalf("expected updated __Secure-OSID in validated cookies: %+v", res.Cookies)
		}
	})

	t.Run("happy_path_cookie_string", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(testFlowHTML("hello\\u0040example.com")))
		}))
		defer srv.Close()

		v := &Validator{BaseURL: srv.URL, HTTPClient: srv.Client(), Now: func() time.Time { return now }}
		res, err := v.ValidateSession(context.Background(), "__Secure-OSID=abc; __Secure-1PSID=def")
		if err != nil {
			t.Fatalf("ValidateSession cookie string failed: %v", err)
		}
		if res.Email != "hello@example.com" {
			t.Fatalf("expected JSON-unescaped email hello@example.com, got %q", res.Email)
		}
	})

	t.Run("set_cookie_revokes_osid", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.SetCookie(w, &http.Cookie{
				Name:   "__Secure-OSID",
				Value:  "",
				Path:   "/",
				MaxAge: -1,
				Secure: true,
			})
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(testFlowHTML("revoked@example.com")))
		}))
		defer srv.Close()

		v := &Validator{BaseURL: srv.URL, HTTPClient: srv.Client(), Now: func() time.Time { return now }}
		_, err := v.ValidateSession(context.Background(), "__Secure-OSID=abc; SID=def")
		if !errors.Is(err, ErrSessionInvalid) || !errors.Is(err, ErrMissingRequiredCookies) {
			t.Fatalf("expected revoked __Secure-OSID to fail with ErrSessionInvalid+ErrMissingRequiredCookies, got %v", err)
		}
	})

	t.Run("redirect_to_accounts_google_com_no_query_leak", func(t *testing.T) {
		secretToken := "secret_continue_token_xyz"
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "https://user:pass@accounts.google.com/ServiceLogin?continue="+secretToken, http.StatusFound)
		}))
		defer srv.Close()

		v := &Validator{BaseURL: srv.URL, HTTPClient: srv.Client(), Now: func() time.Time { return now }}
		_, err := v.ValidateSession(context.Background(), "__Secure-OSID=abc; SID=def")
		if !errors.Is(err, ErrSessionInvalid) {
			t.Fatalf("expected ErrSessionInvalid, got %v", err)
		}
		if !strings.Contains(err.Error(), "accounts.google.com") {
			t.Fatalf("expected redirect host in error, got %v", err)
		}
		if strings.Contains(err.Error(), secretToken) || strings.Contains(err.Error(), "pass") {
			t.Fatalf("error leaked redirect query or userinfo: %v", err)
		}
	})

	t.Run("http_401_403_missing_marker_and_missing_email", func(t *testing.T) {
		cases := []struct {
			name   string
			status int
			body   string
		}{
			{name: "401", status: http.StatusUnauthorized, body: "unauthorized"},
			{name: "403", status: http.StatusForbidden, body: "forbidden"},
			{name: "500", status: http.StatusInternalServerError, body: "oops"},
			{name: "missing_marker", status: http.StatusOK, body: `<html>{"oPEP7c":"a@b.com"}</html>`},
			{name: "missing_email", status: http.StatusOK, body: `<html>boq_labs-ai-sandbox-frontend_123</html>`},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.WriteHeader(tc.status)
					_, _ = w.Write([]byte(tc.body))
				}))
				defer srv.Close()

				v := &Validator{BaseURL: srv.URL, HTTPClient: srv.Client(), Now: func() time.Time { return now }}
				_, err := v.ValidateSession(context.Background(), "__Secure-OSID=abc; SID=def")
				if !errors.Is(err, ErrSessionInvalid) {
					t.Fatalf("expected ErrSessionInvalid for %s, got %v", tc.name, err)
				}
			})
		}
	})

	t.Run("invalid_proxy_does_not_leak_password", func(t *testing.T) {
		proxyPass := "ProxySecretPassword12345"
		_, err := NewHTTPClient(time.Second, "ftp://alice:"+proxyPass+"@proxy.example.com:8080", false)
		if !errors.Is(err, ErrInvalidProxy) {
			t.Fatalf("expected ErrInvalidProxy, got %v", err)
		}
		if strings.Contains(err.Error(), proxyPass) {
			t.Fatalf("proxy error leaked password: %v", err)
		}
	})
}

func TestSessionStorePersistenceUpdateAndSecretHygiene(t *testing.T) {
	t.Parallel()

	key := bytes.Repeat([]byte{0x5A}, vault.AES256KeySize)
	vaultPath := filepath.Join(t.TempDir(), "vault.enc")
	fv, err := vault.NewFileVault(vaultPath, key)
	if err != nil {
		t.Fatalf("NewFileVault: %v", err)
	}

	t1 := time.Date(2026, 4, 15, 10, 0, 0, 0, time.UTC)
	t2 := t1.Add(2 * time.Hour)
	secret1 := "super_secret_osid_first_111"
	secret2 := "super_secret_osid_second_222"

	vk1, updated1, err := SaveSession(fv, SessionRecord{
		Email:     "  Alice@Example.COM ",
		AccountID: "flow-primary",
		Cookies: []StoredCookie{
			{Name: "__Secure-OSID", Value: secret1, Domain: "flow.google.com", HostOnly: true, Path: "/", Secure: true},
		},
	}, t1)
	if err != nil {
		t.Fatalf("first SaveSession: %v", err)
	}
	if vk1 != "flow/session/alice@example.com" || updated1 {
		t.Fatalf("unexpected first save result: key=%q updated=%v", vk1, updated1)
	}

	// Update same email without AccountID -> preserves AccountID and CreatedAt.
	vk2, updated2, err := SaveSession(fv, SessionRecord{
		Email: "alice@example.com",
		Cookies: []StoredCookie{
			{Name: "__Secure-OSID", Value: secret2, Domain: "flow.google.com", HostOnly: true, Path: "/", Secure: true},
		},
	}, t2)
	if err != nil {
		t.Fatalf("second SaveSession: %v", err)
	}
	if vk2 != vk1 || !updated2 {
		t.Fatalf("expected update on same vault key, got key=%q updated=%v", vk2, updated2)
	}

	rawDisk, err := os.ReadFile(vaultPath)
	if err != nil {
		t.Fatalf("read vault.enc: %v", err)
	}
	if strings.Contains(string(rawDisk), secret1) || strings.Contains(string(rawDisk), secret2) {
		t.Fatal("vault.enc leaked plaintext cookie values on disk")
	}

	recByEmail, err := LoadSessionByEmail(fv, "ALICE@example.com")
	if err != nil {
		t.Fatalf("LoadSessionByEmail: %v", err)
	}
	if recByEmail.AccountID != "flow-primary" || !recByEmail.CreatedAt.Equal(t1) || !recByEmail.UpdatedAt.Equal(t2) {
		t.Fatalf("unexpected loaded metadata: %+v", recByEmail)
	}
	if len(recByEmail.Cookies) != 1 || recByEmail.Cookies[0].Value != secret2 {
		t.Fatalf("expected updated cookie secret, got %+v", recByEmail.Cookies)
	}

	recByAccount, err := LoadSession(fv, "flow-primary", "")
	if err != nil || recByAccount.Email != "alice@example.com" {
		t.Fatalf("LoadSession by accountID failed: rec=%+v err=%v", recByAccount, err)
	}

	recByKey, err := LoadSession(fv, "", vk1)
	if err != nil || recByKey.Email != "alice@example.com" {
		t.Fatalf("LoadSession by vaultKey failed: rec=%+v err=%v", recByKey, err)
	}

	if keys, err := fv.Keys(); err != nil || len(keys) != 1 || keys[0] != vk1 {
		t.Fatalf("expected single vault key %q, got %v (err=%v)", vk1, keys, err)
	}
}
