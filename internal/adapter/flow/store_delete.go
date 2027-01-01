package flow

import (
	"errors"
	"strings"

	"github.com/HuangYuChuh/difflo/internal/vault"
)

// DeleteSession idempotently deletes encrypted Flow session records matching vaultKey, email, or accountID.
func DeleteSession(store vault.Vault, accountID, email, vaultKey string) error {
	if store == nil {
		return errors.New("flow: vault store must not be nil")
	}

	cleanAccount := strings.TrimSpace(accountID)
	cleanVaultKey := strings.TrimSpace(vaultKey)
	var candidateKeys []string
	if strings.HasPrefix(cleanVaultKey, SessionPrefix) {
		candidateKeys = append(candidateKeys, cleanVaultKey)
	}
	if k, err := SessionVaultKey(email); err == nil {
		candidateKeys = append(candidateKeys, k)
	}
	if strings.Contains(cleanAccount, "@") {
		if k, err := SessionVaultKey(cleanAccount); err == nil {
			candidateKeys = append(candidateKeys, k)
		}
	}

	return store.Update(func(tx vault.Vault) error {
		for _, k := range candidateKeys {
			if err := tx.Delete(k); err != nil {
				return err
			}
		}
		if cleanAccount == "" {
			return nil
		}
		keys, err := tx.Keys()
		if err != nil {
			return err
		}
		for _, key := range keys {
			if !strings.HasPrefix(key, SessionPrefix) {
				continue
			}
			rec, loadErr := loadSessionByKey(tx, key)
			if loadErr != nil {
				continue
			}
			if strings.TrimSpace(rec.AccountID) == cleanAccount {
				if err := tx.Delete(key); err != nil {
					return err
				}
			}
		}
		return nil
	})
}
