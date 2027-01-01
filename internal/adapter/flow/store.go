package flow

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/HuangYuChuh/difflo/internal/vault"
)

// SessionRecord 是保存在加密凭据库中的单个 Flow 账号会话快照。
type SessionRecord struct {
	Email     string         `json:"email"`
	AccountID string         `json:"account_id,omitempty"`
	Cookies   []StoredCookie `json:"cookies"`
	CreatedAt time.Time      `json:"created_at"`
	UpdatedAt time.Time      `json:"updated_at"`
}

// CanonicalEmail 返回去除首尾空白并转小写的规范邮箱。
func CanonicalEmail(email string) string {
	return strings.ToLower(strings.TrimSpace(email))
}

// SessionVaultKey 根据规范化邮箱生成 Flow 会话在凭据库中的键名。
func SessionVaultKey(email string) (string, error) {
	canonical := CanonicalEmail(email)
	at := strings.Index(canonical, "@")
	if canonical == "" || at <= 0 || at >= len(canonical)-1 || hasWhitespaceOrControl(canonical) {
		return "", errors.New("flow: invalid account email")
	}
	return SessionPrefix + canonical, nil
}

// SaveSession 原子写入或更新加密凭据库中的 Flow 会话记录，按邮箱去重并保留首次创建时间。
func SaveSession(store vault.Vault, record SessionRecord, now time.Time) (vaultKey string, updated bool, err error) {
	if store == nil {
		return "", false, errors.New("flow: vault store must not be nil")
	}
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}

	vaultKey, err = SessionVaultKey(record.Email)
	if err != nil {
		return "", false, err
	}
	record.Email = CanonicalEmail(record.Email)
	record.AccountID = strings.TrimSpace(record.AccountID)

	err = store.Update(func(tx vault.Vault) error {
		toSave := record
		toSave.UpdatedAt = now

		existingSecret, getErr := tx.Get(vaultKey)
		if getErr == nil {
			updated = true
			var existing SessionRecord
			rawExisting := []byte(existingSecret.Expose())
			unmarshalErr := json.Unmarshal(rawExisting, &existing)
			clear(rawExisting)
			if unmarshalErr == nil {
				if !existing.CreatedAt.IsZero() {
					toSave.CreatedAt = existing.CreatedAt.UTC()
				}
				if toSave.AccountID == "" && strings.TrimSpace(existing.AccountID) != "" {
					toSave.AccountID = strings.TrimSpace(existing.AccountID)
				}
			}
		} else if !errors.Is(getErr, vault.ErrSecretNotFound) {
			return getErr
		}

		if toSave.CreatedAt.IsZero() {
			toSave.CreatedAt = now
		}

		encoded, marshalErr := json.Marshal(toSave)
		if marshalErr != nil {
			return fmt.Errorf("flow: encode session record: %w", marshalErr)
		}
		setErr := tx.Set(vaultKey, vault.NewSecretString(string(encoded)))
		clear(encoded)
		return setErr
	})
	if err != nil {
		return "", false, err
	}
	return vaultKey, updated, nil
}

// LoadSessionByEmail 按邮箱从加密凭据库加载 Flow 会话记录。
func LoadSessionByEmail(store vault.Vault, email string) (SessionRecord, error) {
	if store == nil {
		return SessionRecord{}, errors.New("flow: vault store must not be nil")
	}
	key, err := SessionVaultKey(email)
	if err != nil {
		return SessionRecord{}, err
	}
	return loadSessionByKey(store, key)
}

// LoadSession 按显式 vaultKey、邮箱形式的 accountID 或已绑定的 accountID 查找 Flow 会话记录。
func LoadSession(store vault.Vault, accountID, vaultKey string) (SessionRecord, error) {
	if store == nil {
		return SessionRecord{}, errors.New("flow: vault store must not be nil")
	}
	if cleanKey := strings.TrimSpace(vaultKey); cleanKey != "" {
		return loadSessionByKey(store, cleanKey)
	}

	cleanAccount := strings.TrimSpace(accountID)
	if cleanAccount == "" {
		return SessionRecord{}, vault.ErrSecretNotFound
	}

	if strings.Contains(cleanAccount, "@") {
		if key, err := SessionVaultKey(cleanAccount); err == nil {
			rec, loadErr := loadSessionByKey(store, key)
			if loadErr == nil {
				return rec, nil
			}
			if !errors.Is(loadErr, vault.ErrSecretNotFound) {
				return SessionRecord{}, loadErr
			}
		}
	}

	keys, err := store.Keys()
	if err != nil {
		return SessionRecord{}, err
	}
	for _, key := range keys {
		if !strings.HasPrefix(key, SessionPrefix) {
			continue
		}
		rec, loadErr := loadSessionByKey(store, key)
		if loadErr != nil {
			continue
		}
		if rec.AccountID == cleanAccount {
			return rec, nil
		}
	}
	return SessionRecord{}, fmt.Errorf("%w: flow session for account %q", vault.ErrSecretNotFound, cleanAccount)
}

// ListSessions 列出加密凭据库中所有 Flow 会话记录，按规范邮箱升序排列。
func ListSessions(store vault.Vault) ([]SessionRecord, error) {
	if store == nil {
		return nil, errors.New("flow: vault store must not be nil")
	}
	keys, err := store.Keys()
	if err != nil {
		return nil, err
	}
	sessions := make([]SessionRecord, 0, len(keys))
	for _, key := range keys {
		if !strings.HasPrefix(key, SessionPrefix) {
			continue
		}
		rec, loadErr := loadSessionByKey(store, key)
		if loadErr != nil {
			return nil, fmt.Errorf("flow: load session %q: %w", key, loadErr)
		}
		rec.Email = CanonicalEmail(rec.Email)
		rec.AccountID = strings.TrimSpace(rec.AccountID)
		sessions = append(sessions, rec)
	}
	slices.SortFunc(sessions, func(a, b SessionRecord) int {
		if c := strings.Compare(CanonicalEmail(a.Email), CanonicalEmail(b.Email)); c != 0 {
			return c
		}
		return strings.Compare(a.AccountID, b.AccountID)
	})
	return sessions, nil
}

// SaveRotatedSession 在单次凭据库事务中按 UpdatedAt CAS 写回轮换后的会话，避免覆盖并发重导入或复活已删除账号。
func SaveRotatedSession(store vault.Vault, vaultKey string, expectedUpdatedAt time.Time, record SessionRecord, now time.Time) (saved bool, err error) {
	if store == nil {
		return false, errors.New("flow: vault store must not be nil")
	}
	cleanKey := strings.TrimSpace(vaultKey)
	if cleanKey == "" {
		return false, vault.ErrInvalidSecretKey
	}
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}

	err = store.Update(func(tx vault.Vault) error {
		existingSecret, getErr := tx.Get(cleanKey)
		if errors.Is(getErr, vault.ErrSecretNotFound) {
			saved = false
			return nil
		}
		if getErr != nil {
			return getErr
		}

		rawExisting := []byte(existingSecret.Expose())
		var existing SessionRecord
		unmarshalErr := json.Unmarshal(rawExisting, &existing)
		clear(rawExisting)
		if unmarshalErr != nil {
			return fmt.Errorf("flow: decode session record: %w", ErrInvalidCookieFormat)
		}

		if !expectedUpdatedAt.IsZero() && !existing.UpdatedAt.UTC().Equal(expectedUpdatedAt.UTC()) {
			saved = false
			return nil
		}

		toSave := record
		toSave.Email = CanonicalEmail(toSave.Email)
		if toSave.Email == "" {
			toSave.Email = CanonicalEmail(existing.Email)
		}
		toSave.AccountID = strings.TrimSpace(toSave.AccountID)
		if toSave.AccountID == "" && strings.TrimSpace(existing.AccountID) != "" {
			toSave.AccountID = strings.TrimSpace(existing.AccountID)
		}
		if !existing.CreatedAt.IsZero() {
			toSave.CreatedAt = existing.CreatedAt.UTC()
		} else if toSave.CreatedAt.IsZero() {
			toSave.CreatedAt = now
		} else {
			toSave.CreatedAt = toSave.CreatedAt.UTC()
		}
		toSave.UpdatedAt = now

		encoded, marshalErr := json.Marshal(toSave)
		if marshalErr != nil {
			return fmt.Errorf("flow: encode session record: %w", marshalErr)
		}
		setErr := tx.Set(cleanKey, vault.NewSecretString(string(encoded)))
		clear(encoded)
		if setErr != nil {
			return setErr
		}
		saved = true
		return nil
	})
	if err != nil {
		return false, err
	}
	return saved, nil
}

func loadSessionByKey(store vault.Vault, key string) (SessionRecord, error) {
	secret, err := store.Get(key)
	if err != nil {
		return SessionRecord{}, err
	}
	raw := []byte(secret.Expose())
	var rec SessionRecord
	unmarshalErr := json.Unmarshal(raw, &rec)
	clear(raw)
	if unmarshalErr != nil {
		return SessionRecord{}, fmt.Errorf("flow: decode session record: %w", ErrInvalidCookieFormat)
	}
	return rec, nil
}
