package vault

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/gofrs/flock"
)

const (
	// AES256KeySize 是 AES-256-GCM 强制要求的密钥长度（32 字节）。
	AES256KeySize = 32
	// GCMNonceSize 是标准 GCM 随机 Nonce 长度（12 字节）。
	GCMNonceSize = 12

	vaultFileVersion = 1
)

var (
	// ErrInvalidKeySize 表示密钥长度不为 32 字节。
	ErrInvalidKeySize = errors.New("vault: key must be 32 bytes for AES-256-GCM")
	// ErrInvalidSecretKey 表示凭据条目 key 为空或仅包含空白字符。
	ErrInvalidSecretKey = errors.New("vault: secret key name must not be empty")
	// ErrInvalidVaultPath 表示落盘凭据库路径为空。
	ErrInvalidVaultPath = errors.New("vault: file path must not be empty")
	// ErrSecretNotFound 表示目标凭据不存在。
	ErrSecretNotFound = errors.New("vault: secret not found")
	// ErrDecryptFailed 表示认证解密失败（密钥错误、密文被篡改或跨 key AAD 不匹配）。
	ErrDecryptFailed = errors.New("vault: authentication or decryption failed")
	// ErrCorruptVaultFile 表示落盘凭据文件结构损坏或版本不受支持。
	ErrCorruptVaultFile = errors.New("vault: corrupt or unsupported vault file")
)

// Vault 定义凭据加密存储与检索的统一契约。
type Vault interface {
	Set(key string, secret SecretString) error
	Get(key string) (SecretString, error)
	Delete(key string) error
	List() []string
	Keys() ([]string, error)
	Update(func(Vault) error) error
	BindingID(string, SecretString) string
}

type storedEntry struct {
	Nonce      []byte `json:"nonce"`
	Ciphertext []byte `json:"ciphertext"`
}

type vaultDiskEnvelope struct {
	Version int                    `json:"version"`
	Entries map[string]storedEntry `json:"entries"`
}

type cipherEngine struct {
	aead       cipher.AEAD
	bindingKey []byte
}

func newCipherEngine(key []byte) (*cipherEngine, error) {
	if len(key) != AES256KeySize {
		return nil, fmt.Errorf("%w: got %d bytes", ErrInvalidKeySize, len(key))
	}
	clonedKey := bytes.Clone(key)
	defer clear(clonedKey)

	block, err := aes.NewCipher(clonedKey)
	if err != nil {
		return nil, fmt.Errorf("vault: initialize AES cipher: %w", err)
	}
	aead, err := cipher.NewGCMWithNonceSize(block, GCMNonceSize)
	if err != nil {
		return nil, fmt.Errorf("vault: initialize GCM: %w", err)
	}
	derive := hmac.New(sha256.New, clonedKey)
	derive.Write([]byte("difflo/vault/binding-key/v1"))
	return &cipherEngine{aead: aead, bindingKey: derive.Sum(nil)}, nil
}

// 账本只保存本凭据库内稳定的标识，不保存服务商用户编号。
func (c *cipherEngine) bindingID(scope string, subject SecretString) string {
	mac := hmac.New(sha256.New, c.bindingKey)
	mac.Write([]byte(scope + "\x00" + subject.Expose()))
	return hex.EncodeToString(mac.Sum(nil))
}

func (v *MemoryVault) BindingID(scope string, subject SecretString) string {
	return v.engine.bindingID(scope, subject)
}

func (v *FileVault) BindingID(scope string, subject SecretString) string {
	return v.engine.bindingID(scope, subject)
}

func (c *cipherEngine) seal(entryKey string, plaintext string) (storedEntry, error) {
	nonce := make([]byte, GCMNonceSize)
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return storedEntry{}, fmt.Errorf("vault: generate random nonce: %w", err)
	}
	ciphertext := c.aead.Seal(nil, nonce, []byte(plaintext), []byte(entryKey))
	return storedEntry{
		Nonce:      nonce,
		Ciphertext: ciphertext,
	}, nil
}

func (c *cipherEngine) open(entryKey string, entry storedEntry) (SecretString, error) {
	if len(entry.Nonce) != GCMNonceSize || len(entry.Ciphertext) < c.aead.Overhead() {
		return SecretString{}, ErrDecryptFailed
	}
	plaintext, err := c.aead.Open(nil, entry.Nonce, entry.Ciphertext, []byte(entryKey))
	if err != nil {
		return SecretString{}, ErrDecryptFailed
	}
	secret := NewSecretString(string(plaintext))
	clear(plaintext)
	return secret, nil
}

func validateEntryKey(key string) error {
	if strings.TrimSpace(key) == "" {
		return ErrInvalidSecretKey
	}
	return nil
}

func cloneEntry(entry storedEntry) storedEntry {
	return storedEntry{
		Nonce:      bytes.Clone(entry.Nonce),
		Ciphertext: bytes.Clone(entry.Ciphertext),
	}
}

func sortedKeys(entries map[string]storedEntry) []string {
	keys := make([]string, 0, len(entries))
	for k := range entries {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

// MemoryVault 在内存中以真实 AES-256-GCM 密文形态保存凭据，适用于测试与无落盘模式。
type MemoryVault struct {
	mu      sync.RWMutex
	engine  *cipherEngine
	entries map[string]storedEntry
}

// NewMemoryVault 使用 32 字节密钥创建并发安全的内存加密凭据库。
func NewMemoryVault(key []byte) (*MemoryVault, error) {
	engine, err := newCipherEngine(key)
	if err != nil {
		return nil, err
	}
	return &MemoryVault{
		engine:  engine,
		entries: make(map[string]storedEntry),
	}, nil
}

// Set 使用随机 12 字节 Nonce 与绑定 key 的 AAD 加密并写入凭据。
func (v *MemoryVault) Set(key string, secret SecretString) error {
	if err := validateEntryKey(key); err != nil {
		return err
	}
	sealed, err := v.engine.seal(key, secret.Expose())
	if err != nil {
		return err
	}
	v.mu.Lock()
	v.entries[key] = sealed
	v.mu.Unlock()
	return nil
}

// Get 读取并认证解密指定 key 的凭据。
func (v *MemoryVault) Get(key string) (SecretString, error) {
	if err := validateEntryKey(key); err != nil {
		return SecretString{}, err
	}
	v.mu.RLock()
	entry, ok := v.entries[key]
	if ok {
		entry = cloneEntry(entry)
	}
	v.mu.RUnlock()
	if !ok {
		return SecretString{}, fmt.Errorf("%w: %q", ErrSecretNotFound, key)
	}
	return v.engine.open(key, entry)
}

// Delete 移除指定 key 的凭据条目；若目标已不存在则幂等成功。
func (v *MemoryVault) Delete(key string) error {
	if err := validateEntryKey(key); err != nil {
		return err
	}
	v.mu.Lock()
	delete(v.entries, key)
	v.mu.Unlock()
	return nil
}

// List 返回按字典序排列的凭据 key 列表，绝不包含任何凭据明文。
func (v *MemoryVault) List() []string {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return sortedKeys(v.entries)
}

func (v *MemoryVault) Keys() ([]string, error) { return v.List(), nil }

// Update 在一份隔离的密文副本上更新多个条目，回调失败不写入。
func (v *MemoryVault) Update(fn func(Vault) error) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	tx := &MemoryVault{engine: v.engine, entries: maps.Clone(v.entries)}
	if err := fn(tx); err != nil {
		return err
	}
	v.entries = maps.Clone(tx.entries)
	return nil
}

// FileVault 将 AES-256-GCM 密文以 0600 权限原子落盘，支持跨进程重启加载。
type FileVault struct {
	mu      sync.RWMutex
	path    string
	engine  *cipherEngine
	entries map[string]storedEntry
}

// NewFileVault 打开或初始化本地加密凭据文件；若已有条目无法通过当前密钥与 AAD 校验则立即失败。
func NewFileVault(path string, key []byte) (*FileVault, error) {
	cleaned := strings.TrimSpace(path)
	if cleaned == "" {
		return nil, ErrInvalidVaultPath
	}
	engine, err := newCipherEngine(key)
	if err != nil {
		return nil, err
	}

	absPath, err := filepath.Abs(cleaned)
	if err != nil {
		return nil, fmt.Errorf("vault: resolve path: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(absPath), 0o700); err != nil {
		return nil, fmt.Errorf("vault: create directory: %w", err)
	}

	fv := &FileVault{
		path:    absPath,
		engine:  engine,
		entries: make(map[string]storedEntry),
	}

	if err := fv.withLock(true, nil); err != nil {
		return nil, err
	}
	return fv, nil
}

func (fv *FileVault) load(create bool) (map[string]storedEntry, error) {
	raw, err := os.ReadFile(fv.path)
	if err != nil {
		if !create || !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("vault: read file: %w", err)
		}
		if err := fv.persistEntries(fv.entries); err != nil {
			return nil, err
		}
		return fv.entries, nil
	}

	var env vaultDiskEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return nil, fmt.Errorf("%w: invalid JSON envelope", ErrCorruptVaultFile)
	}
	if env.Version != vaultFileVersion || env.Entries == nil {
		return nil, fmt.Errorf("%w: unsupported version %d", ErrCorruptVaultFile, env.Version)
	}

	for entryKey, entry := range env.Entries {
		if err := validateEntryKey(entryKey); err != nil {
			return nil, fmt.Errorf("%w: empty entry key", ErrCorruptVaultFile)
		}
		if _, err := fv.engine.open(entryKey, entry); err != nil {
			return nil, err
		}
	}

	if create {
		if err := os.Chmod(fv.path, 0o600); err != nil {
			return nil, fmt.Errorf("vault: enforce 0600 file mode: %w", err)
		}
	}
	return env.Entries, nil
}

// 原子替换会改变文件本身，锁始终指向同一个独立文件。
func (v *FileVault) withLock(create bool, fn func(Vault) error) (err error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	lock := flock.New(v.path + ".lock")
	if err = lock.Lock(); err != nil {
		return fmt.Errorf("vault: lock: %w", err)
	}
	defer func() { err = errors.Join(err, lock.Close()) }()
	entries, err := v.load(create)
	if err != nil {
		return err
	}
	if fn != nil {
		tx := &MemoryVault{engine: v.engine, entries: entries}
		if err := fn(tx); err != nil {
			return err
		}
		if err := v.persistEntries(tx.entries); err != nil {
			return err
		}
		entries = maps.Clone(tx.entries)
	}
	v.entries = entries
	return nil
}

func (v *FileVault) Update(fn func(Vault) error) error {
	return v.withLock(false, fn)
}

func (v *FileVault) Set(key string, secret SecretString) error {
	return v.Update(func(tx Vault) error { return tx.Set(key, secret) })
}

// Get 读取并认证解密指定 key 的凭据。
func (v *FileVault) Get(key string) (SecretString, error) {
	if err := validateEntryKey(key); err != nil {
		return SecretString{}, err
	}
	if err := v.withLock(false, nil); err != nil {
		return SecretString{}, err
	}
	v.mu.RLock()
	entry, ok := v.entries[key]
	if ok {
		entry = cloneEntry(entry)
	}
	v.mu.RUnlock()
	if !ok {
		return SecretString{}, fmt.Errorf("%w: %q", ErrSecretNotFound, key)
	}
	return v.engine.open(key, entry)
}

func (v *FileVault) Delete(key string) error {
	return v.Update(func(tx Vault) error { return tx.Delete(key) })
}

func (v *FileVault) Keys() ([]string, error) {
	if err := v.withLock(false, nil); err != nil {
		return nil, err
	}
	return v.List(), nil
}

// List 返回最近一次读取的名称快照。需要检查跨进程变化时调用 Keys。
func (v *FileVault) List() []string {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return sortedKeys(v.entries)
}

func (v *FileVault) persistEntries(entries map[string]storedEntry) error {
	env := vaultDiskEnvelope{
		Version: vaultFileVersion,
		Entries: entries,
	}
	encoded, err := json.MarshalIndent(env, "", "  ")
	if err != nil {
		return fmt.Errorf("vault: encode envelope: %w", err)
	}
	encoded = append(encoded, '\n')

	dir := filepath.Dir(v.path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("vault: ensure directory: %w", err)
	}

	tmpFile, err := os.CreateTemp(dir, ".difflo-vault-*.tmp")
	if err != nil {
		return fmt.Errorf("vault: create temp file: %w", err)
	}
	tmpPath := tmpFile.Name()
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.Remove(tmpPath)
		}
	}()

	if err := tmpFile.Chmod(0o600); err != nil {
		_ = tmpFile.Close()
		return fmt.Errorf("vault: chmod temp file: %w", err)
	}
	if _, err := tmpFile.Write(encoded); err != nil {
		_ = tmpFile.Close()
		return fmt.Errorf("vault: write temp file: %w", err)
	}
	if err := tmpFile.Sync(); err != nil {
		_ = tmpFile.Close()
		return fmt.Errorf("vault: sync temp file: %w", err)
	}
	if err := tmpFile.Close(); err != nil {
		return fmt.Errorf("vault: close temp file: %w", err)
	}
	if err := os.Rename(tmpPath, v.path); err != nil {
		return fmt.Errorf("vault: atomic rename: %w", err)
	}
	cleanupTmp = false

	if dirFD, err := os.Open(dir); err == nil {
		_ = dirFD.Sync()
		_ = dirFD.Close()
	}
	return nil
}
