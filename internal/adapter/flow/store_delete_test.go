package flow

import (
	"errors"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/vault"
)

func TestDeleteSessionRemovesByEmailVaultKeyOrAccountID(t *testing.T) {
	key := make([]byte, vault.AES256KeySize)
	for i := range key {
		key[i] = byte(i + 1)
	}
	store, err := vault.NewMemoryVault(key)
	if err != nil {
		t.Fatalf("NewMemoryVault: %v", err)
	}
	if err := store.Set("payg/default", vault.NewSecretString("sk-unrelated")); err != nil {
		t.Fatalf("Set unrelated secret: %v", err)
	}

	now := time.Now().UTC()
	seed := func(accountID, email string) string {
		vk, _, saveErr := SaveSession(store, SessionRecord{
			Email:     email,
			AccountID: accountID,
			Cookies: []StoredCookie{
				{Name: "__Secure-OSID", Value: "osid-" + email, Domain: "flow.google.com", HostOnly: true, Path: "/", Secure: true},
				{Name: "SID", Value: "sid-" + email, Domain: ".google.com", Path: "/", Secure: true},
			},
		}, now)
		if saveErr != nil {
			t.Fatalf("SaveSession(%s): %v", email, saveErr)
		}
		return vk
	}

	vkA := seed("flow-a", "alice@example.com")
	_ = seed("flow-b", "bob@example.com")
	_ = seed("", "carol@example.com")

	if err := DeleteSession(store, "", "", vkA); err != nil {
		t.Fatalf("DeleteSession by vaultKey: %v", err)
	}
	if _, err := LoadSessionByEmail(store, "alice@example.com"); !errors.Is(err, vault.ErrSecretNotFound) {
		t.Fatalf("expected alice deleted, got err=%v", err)
	}

	if err := DeleteSession(store, "flow-b", "", ""); err != nil {
		t.Fatalf("DeleteSession by accountID: %v", err)
	}
	if _, err := LoadSessionByEmail(store, "bob@example.com"); !errors.Is(err, vault.ErrSecretNotFound) {
		t.Fatalf("expected bob deleted, got err=%v", err)
	}

	if err := DeleteSession(store, "", "CAROL@example.com", ""); err != nil {
		t.Fatalf("DeleteSession by email: %v", err)
	}
	if _, err := LoadSessionByEmail(store, "carol@example.com"); !errors.Is(err, vault.ErrSecretNotFound) {
		t.Fatalf("expected carol deleted, got err=%v", err)
	}

	if err := DeleteSession(store, "nonexistent", "missing@example.com", ""); err != nil {
		t.Fatalf("expected idempotent DeleteSession on absent entry, got %v", err)
	}

	unrelated, err := store.Get("payg/default")
	if err != nil || unrelated.Expose() != "sk-unrelated" {
		t.Fatalf("expected unrelated secret preserved, got err=%v", err)
	}
}
