package vault

import (
	"crypto/rand"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sync"
	"testing"
)

func TestFileVaultMultipleProcesses(t *testing.T) {
	const worker = "DIFFLO_TEST_VAULT_WRITER"
	if name := os.Getenv(worker); name != "" {
		writeAccount(t, name)
		return
	}
	dir := t.TempDir()
	key := mustRandomKey(t)
	defer clear(key)
	if err := os.WriteFile(filepath.Join(dir, "master.key"), key, 0o600); err != nil {
		t.Fatal(err)
	}
	runVaultWriters(t, dir, key, worker)
}

func TestVaultRejectsPartialTransactions(t *testing.T) {
	key := mustRandomKey(t)
	defer clear(key)
	mem, err := NewMemoryVault(key)
	if err != nil {
		t.Fatal(err)
	}
	file, err := NewFileVault(filepath.Join(t.TempDir(), "vault.json"), key)
	if err != nil {
		t.Fatal(err)
	}
	for _, store := range []Vault{mem, file} {
		stop := errors.New("stop transaction")
		err := store.Update(func(tx Vault) error {
			if err := tx.Set("subject", NewSecretString(rand.Text())); err != nil {
				return err
			}
			return stop
		})
		if !errors.Is(err, stop) {
			t.Fatal(err)
		}
		if _, err := store.Get("subject"); !errors.Is(err, ErrSecretNotFound) {
			t.Fatal("事务失败后不应留下记录", err)
		}
	}
}

func runVaultWriters(t *testing.T, dir string, key []byte, worker string) {
	t.Helper()
	v, err := NewFileVault(filepath.Join(dir, "accounts.json"), key)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	names := []string{"a", "b", "c", "d"}
	for _, name := range names {
		wg.Go(func() {
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestFileVaultMultipleProcesses$")
			cmd.Dir = dir
			cmd.Env = append(os.Environ(), worker+"="+name)
			if err := cmd.Run(); err != nil {
				t.Errorf("进程 %s 写入失败 %v", name, err)
			}
		})
	}
	wg.Wait()
	got, err := v.Keys()
	if err != nil || !slices.Equal(got, names) {
		t.Fatalf("缺少账号 %v %v", got, err)
	}
}

func writeAccount(t *testing.T, name string) {
	t.Helper()
	key, err := os.ReadFile("master.key")
	if err != nil {
		t.Fatal(err)
	}
	defer clear(key)
	v, err := NewFileVault("accounts.json", key)
	if err != nil {
		t.Fatal(err)
	}
	for range 4 {
		if err := v.Set(name, NewSecretString(rand.Text())); err != nil {
			t.Fatal(err)
		}
	}
}
