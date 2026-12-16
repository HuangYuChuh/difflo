package vault

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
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
	aead cipher.AEAD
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
	return &cipherEngine{aead: aead}, nil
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

	raw, err := os.ReadFile(absPath)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("vault: read file: %w", err)
		}
		if err := fv.persistEntries(fv.entries); err != nil {
			return nil, err
		}
		return fv, nil
	}

	var env vaultDiskEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return nil, fmt.Errorf("%w: invalid JSON envelope", ErrCorruptVaultFile)
	}
	if env.Version != vaultFileVersion {
		return nil, fmt.Errorf("%w: unsupported version %d", ErrCorruptVaultFile, env.Version)
	}

	for entryKey, entry := range env.Entries {
		if err := validateEntryKey(entryKey); err != nil {
			return nil, fmt.Errorf("%w: empty entry key", ErrCorruptVaultFile)
		}
		if _, err := engine.open(entryKey, entry); err != nil {
			return nil, err
		}
		fv.entries[entryKey] = cloneEntry(entry)
	}

	if err := os.Chmod(absPath, 0o600); err != nil {
		return nil, fmt.Errorf("vault: enforce 0600 file mode: %w", err)
	}
	return fv, nil
}

// Set 加密凭据并以临时文件 + 原子重命名方式持久化到磁盘。
func (v *FileVault) Set(key string, secret SecretString) error {
	if err := validateEntryKey(key); err != nil {
		return err
	}
	sealed, err := v.engine.seal(key, secret.Expose())
	if err != nil {
		return err
	}

	v.mu.Lock()
	defer v.mu.Unlock()

	next := make(map[string]storedEntry, len(v.entries)+1)
	for k, entry := range v.entries {
		next[k] = entry
	}
	next[key] = sealed

	if err := v.persistEntries(next); err != nil {
		return err
	}
	v.entries = next
	return nil
}

// Get 读取并认证解密指定 key 的凭据。
func (v *FileVault) Get(key string) (SecretString, error) {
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

// Delete 从内存与磁盘原子移除指定 key 的凭据条目；若目标已不存在则幂等成功。
func (v *FileVault) Delete(key string) error {
	if err := validateEntryKey(key); err != nil {
		return err
	}

	v.mu.Lock()
	defer v.mu.Unlock()

	if _, exists := v.entries[key]; !exists {
		return nil
	}

	next := make(map[string]storedEntry, len(v.entries)-1)
	for k, entry := range v.entries {
		if k != key {
			next[k] = entry
		}
	}

	if err := v.persistEntries(next); err != nil {
		return err
	}
	v.entries = next
	return nil
}

// List 返回按字典序排列的凭据 key 列表，绝不包含任何凭据明文。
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
