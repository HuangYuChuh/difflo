package vault

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
)

func mustRandomKey(t *testing.T) []byte {
	t.Helper()
	key := make([]byte, AES256KeySize)
	if _, err := rand.Read(key); err != nil {
		t.Fatalf("generate random key: %v", err)
	}
	return key
}

func TestKeyValidationAndIsolation(t *testing.T) {
	t.Parallel()

	for _, invalidLen := range []int{0, 1, 16, 24, 31, 33, 64} {
		badKey := make([]byte, invalidLen)
		if _, err := NewMemoryVault(badKey); !errors.Is(err, ErrInvalidKeySize) {
			t.Fatalf("NewMemoryVault(len=%d) err = %v, want ErrInvalidKeySize", invalidLen, err)
		}
		vaultPath := filepath.Join(t.TempDir(), "vault.json")
		if _, err := NewFileVault(vaultPath, badKey); !errors.Is(err, ErrInvalidKeySize) {
			t.Fatalf("NewFileVault(len=%d) err = %v, want ErrInvalidKeySize", invalidLen, err)
		}
	}

	if _, err := NewFileVault("   ", mustRandomKey(t)); !errors.Is(err, ErrInvalidVaultPath) {
		t.Fatalf("NewFileVault(empty path) err = %v, want ErrInvalidVaultPath", err)
	}

	key := mustRandomKey(t)
	originalKey := bytes.Clone(key)
	vaultPath := filepath.Join(t.TempDir(), "vault.json")
	fv, err := NewFileVault(vaultPath, key)
	if err != nil {
		t.Fatalf("NewFileVault: %v", err)
	}
	for i := range key {
		key[i] ^= 0xFF
	}
	if err := fv.Set("kling/acc-1", NewSecretString("super-secret-oauth-token")); err != nil {
		t.Fatalf("Set after caller key mutation: %v", err)
	}

	reopened, err := NewFileVault(vaultPath, originalKey)
	if err != nil {
		t.Fatalf("Reopen with originalKey: %v", err)
	}
	got, err := reopened.Get("kling/acc-1")
	if err != nil {
		t.Fatalf("Get from reopened vault: %v", err)
	}
	if got.Expose() != "super-secret-oauth-token" {
		t.Fatalf("Expose() = %q, want %q", got.Expose(), "super-secret-oauth-token")
	}
}

func TestVaultContract(t *testing.T) {
	t.Parallel()

	factories := []struct {
		name string
		make func(t *testing.T) Vault
	}{
		{
			name: "MemoryVault",
			make: func(t *testing.T) Vault {
				v, err := NewMemoryVault(mustRandomKey(t))
				if err != nil {
					t.Fatalf("NewMemoryVault: %v", err)
				}
				return v
			},
		},
		{
			name: "FileVault",
			make: func(t *testing.T) Vault {
				v, err := NewFileVault(filepath.Join(t.TempDir(), "nested", "creds.json"), mustRandomKey(t))
				if err != nil {
					t.Fatalf("NewFileVault: %v", err)
				}
				return v
			},
		},
	}

	for _, tc := range factories {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			v := tc.make(t)

			for _, badKey := range []string{"", "   ", "\t\n"} {
				if err := v.Set(badKey, NewSecretString("x")); !errors.Is(err, ErrInvalidSecretKey) {
					t.Fatalf("Set(%q) err = %v, want ErrInvalidSecretKey", badKey, err)
				}
				if _, err := v.Get(badKey); !errors.Is(err, ErrInvalidSecretKey) {
					t.Fatalf("Get(%q) err = %v, want ErrInvalidSecretKey", badKey, err)
				}
				if err := v.Delete(badKey); !errors.Is(err, ErrInvalidSecretKey) {
					t.Fatalf("Delete(%q) err = %v, want ErrInvalidSecretKey", badKey, err)
				}
			}

			if _, err := v.Get("missing"); !errors.Is(err, ErrSecretNotFound) {
				t.Fatalf("Get(missing) err = %v, want ErrSecretNotFound", err)
			}

			raw1 := "libtv-oauth-refresh-9f8e7d6c5b4a"
			raw2 := "vidu-cli-token-alpha-beta-gamma"
			if err := v.Set("z/libtv", NewSecretString(raw1)); err != nil {
				t.Fatalf("Set z/libtv: %v", err)
			}
			if err := v.Set("a/vidu", NewSecretString(raw2)); err != nil {
				t.Fatalf("Set a/vidu: %v", err)
			}

			keys := v.List()
			wantKeys := []string{"a/vidu", "z/libtv"}
			if !slices.Equal(keys, wantKeys) {
				t.Fatalf("List() = %v, want %v", keys, wantKeys)
			}
			for _, k := range keys {
				if strings.Contains(k, raw1) || strings.Contains(k, raw2) {
					t.Fatalf("List() leaked secret plaintext in %q", k)
				}
			}

			s1, err := v.Get("z/libtv")
			if err != nil {
				t.Fatalf("Get z/libtv: %v", err)
			}
			if s1.Expose() != raw1 || s1.Value() != raw1 {
				t.Fatalf("Expose/Value mismatch: got %q / %q, want %q", s1.Expose(), s1.Value(), raw1)
			}

			updated := "libtv-oauth-refresh-rotated-new"
			if err := v.Set("z/libtv", NewSecretString(updated)); err != nil {
				t.Fatalf("overwrite Set z/libtv: %v", err)
			}
			s1Updated, err := v.Get("z/libtv")
			if err != nil {
				t.Fatalf("Get updated z/libtv: %v", err)
			}
			if s1Updated.Expose() != updated {
				t.Fatalf("updated Expose() = %q, want %q", s1Updated.Expose(), updated)
			}

			if err := v.Delete("z/libtv"); err != nil {
				t.Fatalf("Delete z/libtv: %v", err)
			}
			if err := v.Delete("z/libtv"); err != nil {
				t.Fatalf("idempotent Delete z/libtv: %v", err)
			}
			if _, err := v.Get("z/libtv"); !errors.Is(err, ErrSecretNotFound) {
				t.Fatalf("Get after Delete err = %v, want ErrSecretNotFound", err)
			}
			if !slices.Equal(v.List(), []string{"a/vidu"}) {
				t.Fatalf("List() after Delete = %v, want [a/vidu]", v.List())
			}
		})
	}
}

func TestNonceUniquenessTamperingWrongKeyAndCrossKeyAAD(t *testing.T) {
	t.Parallel()

	key1 := mustRandomKey(t)
	key2 := mustRandomKey(t)
	dir := t.TempDir()
	vaultPath := filepath.Join(dir, "vault.enc.json")

	fv, err := NewFileVault(vaultPath, key1)
	if err != nil {
		t.Fatalf("NewFileVault: %v", err)
	}

	info, err := os.Stat(vaultPath)
	if err != nil {
		t.Fatalf("Stat initial vault file: %v", err)
	}
	if runtime.GOOS != "windows" {
		if perm := info.Mode().Perm(); perm != 0o600 {
			t.Fatalf("initial vault perm = %04o, want 0600", perm)
		}
	}

	const plaintext = "dreamina-secret-credential-value-123456"
	seenNonces := make(map[string]struct{})
	seenCiphertexts := make(map[string]struct{})

	for i := 0; i < 32; i++ {
		if err := fv.Set("dreamina/acc1", NewSecretString(plaintext)); err != nil {
			t.Fatalf("Set iteration %d: %v", i, err)
		}
		rawBytes, err := os.ReadFile(vaultPath)
		if err != nil {
			t.Fatalf("ReadFile iteration %d: %v", i, err)
		}
		if bytes.Contains(rawBytes, []byte(plaintext)) {
			t.Fatalf("vault file on disk contains raw plaintext")
		}
		var env vaultDiskEnvelope
		if err := json.Unmarshal(rawBytes, &env); err != nil {
			t.Fatalf("Unmarshal envelope: %v", err)
		}
		entry := env.Entries["dreamina/acc1"]
		if len(entry.Nonce) != GCMNonceSize {
			t.Fatalf("nonce length = %d, want %d", len(entry.Nonce), GCMNonceSize)
		}
		nonceHex := fmt.Sprintf("%x", entry.Nonce)
		ctHex := fmt.Sprintf("%x", entry.Ciphertext)
		if _, dup := seenNonces[nonceHex]; dup {
			t.Fatalf("duplicate 12-byte nonce generated on iteration %d: %s", i, nonceHex)
		}
		if _, dup := seenCiphertexts[ctHex]; dup {
			t.Fatalf("duplicate ciphertext generated on iteration %d", i)
		}
		seenNonces[nonceHex] = struct{}{}
		seenCiphertexts[ctHex] = struct{}{}
	}

	if err := fv.Set("dreamina/acc2", NewSecretString("other-account-secret")); err != nil {
		t.Fatalf("Set dreamina/acc2: %v", err)
	}

	info, err = os.Stat(vaultPath)
	if err != nil {
		t.Fatalf("Stat updated vault file: %v", err)
	}
	if runtime.GOOS != "windows" {
		if perm := info.Mode().Perm(); perm != 0o600 {
			t.Fatalf("updated vault perm = %04o, want 0600", perm)
		}
	}

	if err := os.Chmod(vaultPath, 0o644); err != nil {
		t.Fatalf("Chmod 0644: %v", err)
	}
	reopened, err := NewFileVault(vaultPath, key1)
	if err != nil {
		t.Fatalf("Reopen with key1: %v", err)
	}
	info, err = os.Stat(vaultPath)
	if err != nil {
		t.Fatalf("Stat reopened vault file: %v", err)
	}
	if runtime.GOOS != "windows" {
		if perm := info.Mode().Perm(); perm != 0o600 {
			t.Fatalf("reopened vault perm = %04o, want 0600", perm)
		}
	}
	got1, err := reopened.Get("dreamina/acc1")
	if err != nil || got1.Expose() != plaintext {
		t.Fatalf("reopened Get acc1 = (%q, %v), want %q", got1.Expose(), err, plaintext)
	}

	if _, err := NewFileVault(vaultPath, key2); !errors.Is(err, ErrDecryptFailed) {
		t.Fatalf("NewFileVault(wrong key) err = %v, want ErrDecryptFailed", err)
	}

	goodBytes, err := os.ReadFile(vaultPath)
	if err != nil {
		t.Fatalf("ReadFile goodBytes: %v", err)
	}

	tamperedCTPath := filepath.Join(dir, "tampered-ct.json")
	var ctEnv vaultDiskEnvelope
	if err := json.Unmarshal(goodBytes, &ctEnv); err != nil {
		t.Fatalf("Unmarshal goodBytes: %v", err)
	}
	acc1Entry := ctEnv.Entries["dreamina/acc1"]
	acc1Entry.Ciphertext[0] ^= 0x01
	ctEnv.Entries["dreamina/acc1"] = acc1Entry
	tamperedCTBytes, _ := json.Marshal(ctEnv)
	if err := os.WriteFile(tamperedCTPath, tamperedCTBytes, 0o600); err != nil {
		t.Fatalf("WriteFile tamperedCTPath: %v", err)
	}
	if _, err := NewFileVault(tamperedCTPath, key1); !errors.Is(err, ErrDecryptFailed) {
		t.Fatalf("NewFileVault(tampered ciphertext) err = %v, want ErrDecryptFailed", err)
	}

	tamperedNoncePath := filepath.Join(dir, "tampered-nonce.json")
	var nonceEnv vaultDiskEnvelope
	_ = json.Unmarshal(goodBytes, &nonceEnv)
	nonceEntry := nonceEnv.Entries["dreamina/acc1"]
	nonceEntry.Nonce[0] ^= 0x80
	nonceEnv.Entries["dreamina/acc1"] = nonceEntry
	tamperedNonceBytes, _ := json.Marshal(nonceEnv)
	_ = os.WriteFile(tamperedNoncePath, tamperedNonceBytes, 0o600)
	if _, err := NewFileVault(tamperedNoncePath, key1); !errors.Is(err, ErrDecryptFailed) {
		t.Fatalf("NewFileVault(tampered nonce) err = %v, want ErrDecryptFailed", err)
	}

	swappedAADPath := filepath.Join(dir, "swapped-aad.json")
	var aadEnv vaultDiskEnvelope
	_ = json.Unmarshal(goodBytes, &aadEnv)
	aadEnv.Entries["dreamina/acc2"] = aadEnv.Entries["dreamina/acc1"]
	swappedAADBytes, _ := json.Marshal(aadEnv)
	_ = os.WriteFile(swappedAADPath, swappedAADBytes, 0o600)
	if _, err := NewFileVault(swappedAADPath, key1); !errors.Is(err, ErrDecryptFailed) {
		t.Fatalf("NewFileVault(cross-key AAD swap) err = %v, want ErrDecryptFailed", err)
	}

	mv, err := NewMemoryVault(key1)
	if err != nil {
		t.Fatalf("NewMemoryVault: %v", err)
	}
	if err := mv.Set("key-alpha", NewSecretString(plaintext)); err != nil {
		t.Fatalf("mv.Set: %v", err)
	}
	mv.mu.Lock()
	mv.entries["key-beta"] = cloneEntry(mv.entries["key-alpha"])
	mv.mu.Unlock()
	if _, err := mv.Get("key-beta"); !errors.Is(err, ErrDecryptFailed) {
		t.Fatalf("MemoryVault Get(cross-key AAD copy) err = %v, want ErrDecryptFailed", err)
	}
}

func TestSecretStringAndRedactionZeroLeakage(t *testing.T) {
	t.Parallel()

	const rawSecret = "sk-live-UltraSecretToken9876543210XYZ"
	secret := NewSecretString(rawSecret)

	if secret.IsEmpty() {
		t.Fatalf("IsEmpty() = true for non-empty secret")
	}
	if !NewSecretString("").IsEmpty() {
		t.Fatalf("IsEmpty() = false for empty secret")
	}

	type configPayload struct {
		Account string       `json:"account"`
		Token   SecretString `json:"token"`
	}
	payload := configPayload{Account: "acc-01", Token: secret}

	formattedSamples := []string{
		fmt.Sprint(secret),
		fmt.Sprintf("%s", secret),
		fmt.Sprintf("%v", secret),
		fmt.Sprintf("%+v", secret),
		fmt.Sprintf("%#v", secret),
		fmt.Sprintf("%q", secret),
		fmt.Sprintf("%x", secret),
		fmt.Sprintf("%X", secret),
		fmt.Sprintf("%+v", payload),
		fmt.Sprintf("%#v", payload),
		fmt.Errorf("upstream call failed for token=%v err=%s", secret, secret).Error(),
	}
	for idx, out := range formattedSamples {
		if strings.Contains(out, rawSecret) {
			t.Fatalf("fmt sample #%d leaked raw secret: %s", idx, out)
		}
	}

	jsonBytes, err := json.Marshal(map[string]any{
		"payload": payload,
		"direct":  secret,
		"ptr":     &secret,
	})
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	if bytes.Contains(jsonBytes, []byte(rawSecret)) {
		t.Fatalf("json.Marshal leaked raw secret: %s", string(jsonBytes))
	}
	if !bytes.Contains(jsonBytes, []byte(RedactedPlaceholder)) {
		t.Fatalf("json.Marshal missing %s: %s", RedactedPlaceholder, string(jsonBytes))
	}

	textBytes, err := secret.MarshalText()
	if err != nil || string(textBytes) != RedactedPlaceholder {
		t.Fatalf("MarshalText() = (%q, %v), want %q", string(textBytes), err, RedactedPlaceholder)
	}

	var textLogBuf, jsonLogBuf bytes.Buffer
	textLogger := slog.New(slog.NewTextHandler(&textLogBuf, nil))
	jsonLogger := slog.New(slog.NewJSONHandler(&jsonLogBuf, nil))

	textLogger.Info("dispatching request",
		slog.Any("secret", secret),
		slog.Group("auth", slog.Any("bearer", secret), slog.Any("payload", payload)),
	)
	jsonLogger.Error("upstream rejected auth",
		slog.Any("secret", secret),
		slog.Group("auth", slog.Any("bearer", secret), slog.Any("payload", payload)),
	)

	if strings.Contains(textLogBuf.String(), rawSecret) {
		t.Fatalf("slog TextHandler leaked raw secret: %s", textLogBuf.String())
	}
	if strings.Contains(jsonLogBuf.String(), rawSecret) {
		t.Fatalf("slog JSONHandler leaked raw secret: %s", jsonLogBuf.String())
	}
	if !strings.Contains(textLogBuf.String(), RedactedPlaceholder) || !strings.Contains(jsonLogBuf.String(), RedactedPlaceholder) {
		t.Fatalf("slog output missing %s", RedactedPlaceholder)
	}

	jwt := "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.SflKxwRJSMeKKF2QT4fwpMeJf36POk6yJV_adQssw5c"
	ghToken := "ghp_1234567890abcdefABCDEF1234567890abcd"
	googleToken := "ya29.a0AfH6SMBxSecretGoogleOAuthTokenValue12345"
	dirtyErr := fmt.Sprintf(
		`POST /v1/jobs?api_key=key_abc123&refresh_token=rt_xyz987 failed: `+
			`Authorization: Bearer tok_bearer_secret_111`+"\n"+
			`Cookie: sid=cookie_val_222; theme=dark`+"\n"+
			`body={"access_token":"at_json_333","client_secret":"cs_json_444","status":"unauthorized"} `+
			`cmd="vidu-cli --api-key cli_secret_555" jwt=%s gh=%s g=%s raw=%s`,
		jwt, ghToken, googleToken, rawSecret,
	)
	cleanErr := Redact(dirtyErr)
	for _, secretPiece := range []string{
		"key_abc123",
		"rt_xyz987",
		"tok_bearer_secret_111",
		"cookie_val_222",
		"at_json_333",
		"cs_json_444",
		"cli_secret_555",
		jwt,
		ghToken,
		googleToken,
		rawSecret,
	} {
		if strings.Contains(cleanErr, secretPiece) {
			t.Fatalf("Redact failed to scrub %q in:\n%s", secretPiece, cleanErr)
		}
	}
	if !strings.Contains(cleanErr, `"status":"unauthorized"`) {
		t.Fatalf("Redact over-scrubbed non-sensitive JSON status field:\n%s", cleanErr)
	}

	origHeaders := http.Header{
		"Authorization": []string{"Bearer header_secret_1"},
		"Cookie":        []string{"session=header_secret_2"},
		"X-API-Key":     []string{"header_secret_3"},
		"Content-Type":  []string{"application/json"},
		"X-Debug-Note":  []string{"retry with token=inline_header_secret_4"},
	}
	safeHeaders := RedactHeaders(origHeaders)
	if origHeaders.Get("Authorization") != "Bearer header_secret_1" {
		t.Fatalf("RedactHeaders mutated caller's original header")
	}
	for _, leaked := range []string{"header_secret_1", "header_secret_2", "header_secret_3", "inline_header_secret_4"} {
		rawHdr, _ := json.Marshal(safeHeaders)
		if bytes.Contains(rawHdr, []byte(leaked)) {
			t.Fatalf("RedactHeaders leaked %q: %s", leaked, string(rawHdr))
		}
	}
	if safeHeaders.Get("Content-Type") != "application/json" {
		t.Fatalf("RedactHeaders altered Content-Type: %q", safeHeaders.Get("Content-Type"))
	}

	origMap := map[string]any{
		"provider":      "libtv",
		"prompt_tokens": 256,
		"max_tokens":    1024,
		"access_token":  "map_at_secret_1",
		"refreshToken":  "map_rt_secret_2",
		"api_key":       "map_ak_secret_3",
		"vidu_token":    "map_vt_secret_4",
		"wrapped":       secret,
		"nested": map[string]any{
			"cookie":        "nested_cookie_secret_5",
			"authorization": "Bearer nested_auth_6",
			"error":         "upstream returned api_key=nested_inline_7",
		},
		"env": map[string]string{
			"DREAMINA_SECRET": "env_secret_8",
			"REGION":          "hk",
		},
	}
	safeMap := RedactMap(origMap)
	if origMap["access_token"] != "map_at_secret_1" {
		t.Fatalf("RedactMap mutated caller's original map")
	}
	if safeMap["prompt_tokens"] != 256 || safeMap["max_tokens"] != 1024 || safeMap["provider"] != "libtv" {
		t.Fatalf("RedactMap corrupted non-sensitive fields: %#v", safeMap)
	}
	safeMapJSON, err := json.Marshal(safeMap)
	if err != nil {
		t.Fatalf("Marshal safeMap: %v", err)
	}
	for _, leaked := range []string{
		"map_at_secret_1",
		"map_rt_secret_2",
		"map_ak_secret_3",
		"map_vt_secret_4",
		rawSecret,
		"nested_cookie_secret_5",
		"nested_auth_6",
		"nested_inline_7",
		"env_secret_8",
	} {
		if bytes.Contains(safeMapJSON, []byte(leaked)) {
			t.Fatalf("RedactMap leaked %q in %s", leaked, string(safeMapJSON))
		}
	}
}

func TestVaultConcurrencyAndAtomicPersistence(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	vaultPath := filepath.Join(dir, "concurrent-vault.json")
	key := mustRandomKey(t)

	fv, err := NewFileVault(vaultPath, key)
	if err != nil {
		t.Fatalf("NewFileVault: %v", err)
	}
	mv, err := NewMemoryVault(key)
	if err != nil {
		t.Fatalf("NewMemoryVault: %v", err)
	}

	for _, v := range []Vault{mv, fv} {
		var wg sync.WaitGroup
		for worker := 0; worker < 12; worker++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				k := fmt.Sprintf("provider/acc-%02d", id%4)
				for iter := 0; iter < 10; iter++ {
					val := fmt.Sprintf("secret-w%d-i%d", id, iter)
					if err := v.Set(k, NewSecretString(val)); err != nil {
						t.Errorf("Set(%s): %v", k, err)
						return
					}
					_, _ = v.Get(k)
					_ = v.List()
					if iter%4 == 3 {
						if err := v.Delete(k); err != nil {
							t.Errorf("Delete(%s): %v", k, err)
							return
						}
					}
				}
			}(worker)
		}
		wg.Wait()
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	if len(entries) != 2 || entries[0].Name() != "concurrent-vault.json" || entries[1].Name() != "concurrent-vault.json.lock" {
		t.Fatalf("unexpected files left in vault dir: %v", entries)
	}

	reopened, err := NewFileVault(vaultPath, key)
	if err != nil {
		t.Fatalf("Reopen concurrent FileVault: %v", err)
	}
	for _, k := range reopened.List() {
		s, err := reopened.Get(k)
		if err != nil {
			t.Fatalf("Get(%s) after concurrent run: %v", k, err)
		}
		if !strings.HasPrefix(s.Expose(), "secret-") {
			t.Fatalf("unexpected decrypted value for %s: %q", k, s.Expose())
		}
	}
}

func TestRedactionAdversarialRegressions(t *testing.T) {
	t.Parallel()

	sample := strings.Join([]string{
		"GEMINI_API_KEY=AIzaSyDummySecretKey123456789012345",
		"OPENAI_API_KEY=custom_openai_secret_999",
		"DREAMINA_REFRESH_TOKEN=rt_prefixed_secret_111",
		"VIDU_COOKIE=sid_prefixed_cookie_222",
		"provider_api_key=snake_key_333",
		"userRefreshToken=camel_refresh_444",
		"GET /v1/models?google_api_key=query_prefixed_555&page=2",
		`{"apiToken":"json_camel_tok_666","botToken":"json_bot_tok_777","max_tokens":"512"}`,
		"upstream failed (Authorization: Token inline_auth_tok_888)",
		"headers: Cookie: sid=multi_c1_999; __Host-sess=multi_c2_000",
		"dreamina --api-key=cli_eq_secret_1234 --region=cn",
		"dsn=postgres://admin:pg_userinfo_secret_5678@127.0.0.1:5432/difflo",
	}, "\n")

	scrubbed := Redact(sample)
	for _, secret := range []string{
		"AIzaSyDummySecretKey123456789012345",
		"custom_openai_secret_999",
		"rt_prefixed_secret_111",
		"sid_prefixed_cookie_222",
		"snake_key_333",
		"camel_refresh_444",
		"query_prefixed_555",
		"json_camel_tok_666",
		"json_bot_tok_777",
		"inline_auth_tok_888",
		"multi_c1_999",
		"multi_c2_000",
		"cli_eq_secret_1234",
		"pg_userinfo_secret_5678",
	} {
		if strings.Contains(scrubbed, secret) {
			t.Fatalf("Redact leaked %q in:\n%s", secret, scrubbed)
		}
	}
	if !strings.Contains(scrubbed, "page=2") || !strings.Contains(scrubbed, `"max_tokens":"512"`) || !strings.Contains(scrubbed, "--region=cn") {
		t.Fatalf("Redact over-scrubbed safe fields:\n%s", scrubbed)
	}

	type nestedCredStruct struct {
		Provider     string `json:"provider"`
		RefreshToken string `json:"refresh_token"`
		APIToken     string `json:"apiToken"`
	}

	vals := url.Values{
		"google_api_key": []string{"url_val_secret_1"},
		"format":         []string{"mp4"},
	}
	cookie := &http.Cookie{Name: "session_id", Value: "cookie_struct_secret_2"}

	complexMap := map[string]any{
		"query":   vals,
		"multi":   map[string][]string{"x-auth-token": {"multi_map_secret_3"}},
		"raw_msg": json.RawMessage(`{"clientSecret":"raw_json_secret_4","ok":true}`),
		"bytes":   []byte("DREAMINA_REFRESH_TOKEN=bytes_secret_5"),
		"cookie":  cookie,
		"items": []map[string]any{
			{"viduToken": "slice_map_secret_6", "name": "clip-1"},
		},
		"struct": nestedCredStruct{
			Provider:     "kling",
			RefreshToken: "struct_rt_secret_7",
			APIToken:     "struct_api_tok_8",
		},
	}

	redactedMap := RedactMap(complexMap)
	if vals.Get("google_api_key") != "url_val_secret_1" || cookie.Value != "cookie_struct_secret_2" {
		t.Fatalf("RedactMap mutated caller's url.Values or http.Cookie")
	}

	encoded, err := json.Marshal(redactedMap)
	if err != nil {
		t.Fatalf("Marshal redactedMap: %v", err)
	}
	for _, secret := range []string{
		"url_val_secret_1",
		"cookie_struct_secret_2",
		"multi_map_secret_3",
		"raw_json_secret_4",
		"bytes_secret_5",
		"slice_map_secret_6",
		"struct_rt_secret_7",
		"struct_api_tok_8",
	} {
		if bytes.Contains(encoded, []byte(secret)) {
			t.Fatalf("RedactMap leaked %q in %s", secret, string(encoded))
		}
	}
}

func TestRedactUnifiedQueryKeyAndGoogleRefreshToken(t *testing.T) {
	t.Parallel()

	rawRefresh := "1//0gSECRET_REFRESH_VALUE_999"
	rawQueryKey := "my_query_secret_value_42"
	input := `upstream failed: GET https://api.example.com/v1/render?key=` + rawQueryKey + `&format=png refresh=` + rawRefresh
	out := Redact(input)

	for _, secret := range []string{rawRefresh, rawQueryKey} {
		if strings.Contains(out, secret) {
			t.Fatalf("Redact leaked %q in %q", secret, out)
		}
	}
	if !strings.Contains(out, "format=png") {
		t.Fatalf("Redact unexpectedly stripped non-sensitive query param: %q", out)
	}
}

func TestRedactNestedUploadCredentials(t *testing.T) {
	t.Parallel()
	raw := `{"ticket":"private-value","ticket_count":7,"url":"https:\/\/cdn.example.com\/a?kssig=first\/last&version=2"}`
	for depth := 0; depth < 4; depth++ {
		clean := Redact("MCP: " + raw)
		if strings.Contains(clean, "private-value") || strings.Contains(clean, "last") ||
			!strings.Contains(clean, "ticket_count") || !strings.Contains(clean, "version=2") {
			t.Errorf("第 %d 层转义的上传凭据或诊断字段脱敏错误", depth)
		}
		next, err := json.Marshal(map[string]string{"text": raw})
		if err != nil {
			t.Fatal(err)
		}
		raw = string(next)
	}
}

func TestRedactKlingTicketsEscapedJSONMultipartAndURLSignatures(t *testing.T) {
	t.Parallel()

	for _, sensitiveKey := range []string{
		"ticket", "Ticket", "upload_ticket", "uploadTicket",
		"accessKeyId", "access_key_id", "OSSAccessKeyId", "oss_access_key_id",
		"code_verifier", "codeVerifier", "Mcp-Session-Id", "mcp-session-id",
		"kssig", "auth_key", "X-Amz-Signature", "X-Amz-Credential", "x-amz-security-token",
	} {
		if !IsSensitiveKey(sensitiveKey) {
			t.Fatalf("expected IsSensitiveKey(%q) == true", sensitiveKey)
		}
	}
	for _, safeKey := range []string{
		"ticket_count", "ticketCount", "ticket_id", "ticketId", "ticket_status",
		"error_code", "errorCode", "status_code", "code_challenge", "code_challenge_method",
	} {
		if IsSensitiveKey(safeKey) {
			t.Fatalf("expected IsSensitiveKey(%q) == false", safeKey)
		}
	}

	presignedURL := (&url.URL{Scheme: "https", Host: "ks3-upload-unit", Path: "/kling/ref.png"}).String() +
		"?kssig=ks_sig_secret_101&auth_key=auth_key_secret_202" +
		"&X-Amz-Credential=amz_cred_secret_303&X-Amz-Signature=amz_sig_secret_404" +
		"&x-amz-security-token=amz_sts_secret_505&version=2"

	innerPayload, _ := json.Marshal(map[string]any{
		"ticket":         "kling_ticket_secret_606",
		"upload_ticket":  "kling_upload_ticket_secret_707",
		"OSSAccessKeyId": "oss_akid_secret_808",
		"accessKeyId":    "generic_akid_secret_909",
		"code_verifier":  "pkce_verifier_secret_010",
		"upload_url":     presignedURL,
		"ticket_count":   "3",
		"error_code":     "E_RATE_LIMIT",
	})
	mcpEnvelope, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      7,
		"result":  map[string]any{"content": []map[string]any{{"type": "text", "text": string(innerPayload)}}},
	})
	multipartDump := strings.Join([]string{
		"--klingBoundary99",
		`Content-Disposition: form-data; name="ticket"`, "", "mp_ticket_secret_111",
		"--klingBoundary99",
		`Content-Disposition: form-data; name="OSSAccessKeyId"`, "", "mp_oss_akid_secret_222",
		"--klingBoundary99",
		`Content-Disposition: form-data; name="ticket_count"`, "", "5",
		"--klingBoundary99",
		`Content-Disposition: form-data; name="error_code"`, "", "E_UPSTREAM_400",
		"--klingBoundary99--",
	}, "\r\n")

	combinedLog := fmt.Sprintf(
		"Mcp-Session-Id: mcp_sess_secret_333\n--code-verifier=cli_verifier_secret_444\nmcp_body=%s\nmultipart=%s",
		string(mcpEnvelope),
		multipartDump,
	)
	scrubbed := Redact(combinedLog)
	for _, secret := range []string{
		"ks_sig_secret_101", "auth_key_secret_202", "amz_cred_secret_303", "amz_sig_secret_404", "amz_sts_secret_505",
		"kling_ticket_secret_606", "kling_upload_ticket_secret_707", "oss_akid_secret_808", "generic_akid_secret_909",
		"pkce_verifier_secret_010", "mp_ticket_secret_111", "mp_oss_akid_secret_222", "mcp_sess_secret_333", "cli_verifier_secret_444",
	} {
		if strings.Contains(scrubbed, secret) {
			t.Fatalf("Redact leaked %q in:\n%s", secret, scrubbed)
		}
	}
	for _, preserved := range []string{
		`\"ticket_count\":\"3\"`, `\"error_code\":\"E_RATE_LIMIT\"`, "version=2",
		`name="ticket_count"`, "\r\n5\r\n", "E_UPSTREAM_400",
	} {
		if !strings.Contains(scrubbed, preserved) {
			t.Fatalf("Redact over-scrubbed safe diagnostic fragment %q in:\n%s", preserved, scrubbed)
		}
	}
	if got := RedactHeaders(http.Header{"Mcp-Session-Id": {"hdr_sess_555"}}).Get("Mcp-Session-Id"); got != RedactedPlaceholder {
		t.Fatalf("expected Mcp-Session-Id header redacted, got %q", got)
	}
}
