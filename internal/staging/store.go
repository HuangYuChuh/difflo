package staging

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const (
	MimeJPEG = "image/jpeg"
	MimePNG  = "image/png"
	MimeWebP = "image/webp"
	MimeMP4  = "video/mp4"
	MimeMP3  = "audio/mpeg"
	MimeWAV  = "audio/wav"

	MaxImageBytes int64 = 20 << 20
	MaxAudioBytes int64 = 100 << 20
	MaxVideoBytes int64 = 100 << 20

	AssetIDPrefix    = "ast_"
	assetIDHexLength = 24
	maxFilenameBytes = 255
)

var (
	ErrEmptyAsset        = errors.New("staging: asset data must not be empty")
	ErrUnsupportedFormat = errors.New("staging: unsupported media format")
	ErrAssetTooLarge     = errors.New("staging: asset exceeds maximum allowed size")
	ErrInvalidAssetID    = errors.New("staging: invalid asset_id")
	ErrAssetNotFound     = errors.New("staging: asset not found")
	ErrInvalidStoreDir   = errors.New("staging: base directory must not be empty")
)

// AssetMeta describes validated, content-addressed media metadata.
type AssetMeta struct {
	AssetID   string    `json:"asset_id"`
	Filename  string    `json:"filename,omitempty"`
	MimeType  string    `json:"mime_type"`
	SizeBytes int64     `json:"size_bytes"`
	SHA256    string    `json:"sha256"`
	CreatedAt time.Time `json:"created_at"`
}

// AssetData pairs content-addressed metadata with a defensive copy of the raw media payload.
type AssetData struct {
	Meta AssetMeta
	Data []byte
}

// AssetStore persists and retrieves content-addressed reference media assets.
type AssetStore interface {
	Save(ctx context.Context, filename, declaredContentType string, data []byte) (AssetMeta, error)
	Load(ctx context.Context, assetID string) (AssetData, error)
	Stat(ctx context.Context, assetID string) (AssetMeta, error)
}

func validateLookup(ctx context.Context, assetID string) error {
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	if !IsValidAssetID(assetID) {
		return fmt.Errorf("%w: %q", ErrInvalidAssetID, assetID)
	}
	return nil
}

// MemoryAssetStore stores content-addressed media assets in memory for tests and ephemeral runs.
type MemoryAssetStore struct {
	mu      sync.RWMutex
	entries map[string]AssetData
}

func NewMemoryAssetStore() *MemoryAssetStore {
	return &MemoryAssetStore{entries: make(map[string]AssetData)}
}

func (s *MemoryAssetStore) Save(ctx context.Context, filename, _ string, data []byte) (AssetMeta, error) {
	if ctx != nil && ctx.Err() != nil {
		return AssetMeta{}, ctx.Err()
	}
	meta, _, err := inspectPayload(filename, data)
	if err != nil {
		return AssetMeta{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if existing, ok := s.entries[meta.AssetID]; ok && existing.Meta.SHA256 == meta.SHA256 {
		out := existing.Meta
		out.Filename = meta.Filename
		return out, nil
	}
	s.entries[meta.AssetID] = AssetData{Meta: meta, Data: bytes.Clone(data)}
	return meta, nil
}

func (s *MemoryAssetStore) Load(ctx context.Context, assetID string) (AssetData, error) {
	if err := validateLookup(ctx, assetID); err != nil {
		return AssetData{}, err
	}
	s.mu.RLock()
	entry, ok := s.entries[assetID]
	s.mu.RUnlock()
	if !ok {
		return AssetData{}, fmt.Errorf("%w: %s", ErrAssetNotFound, assetID)
	}
	return AssetData{Meta: entry.Meta, Data: bytes.Clone(entry.Data)}, nil
}

func (s *MemoryAssetStore) Stat(ctx context.Context, assetID string) (AssetMeta, error) {
	loaded, err := s.Load(ctx, assetID)
	return loaded.Meta, err
}

// FileAssetStore persists content-addressed media assets on local disk with atomic rename and traversal guards.
type FileAssetStore struct {
	mu  sync.RWMutex
	dir string
}

func NewFileAssetStore(baseDir string) (*FileAssetStore, error) {
	cleaned := strings.TrimSpace(baseDir)
	if cleaned == "" {
		return nil, ErrInvalidStoreDir
	}
	absDir, err := filepath.Abs(cleaned)
	if err != nil {
		return nil, errors.New("staging: resolve base directory failed")
	}
	if err := os.MkdirAll(absDir, 0o700); err != nil {
		return nil, errors.New("staging: create base directory failed")
	}
	if realDir, err := filepath.EvalSymlinks(absDir); err == nil {
		absDir = realDir
	}
	info, err := os.Stat(absDir)
	if err != nil || !info.IsDir() {
		return nil, fmt.Errorf("%w: invalid directory", ErrInvalidStoreDir)
	}
	return &FileAssetStore{dir: absDir}, nil
}

func (s *FileAssetStore) BaseDir() string { return s.dir }

func (s *FileAssetStore) Save(ctx context.Context, filename, _ string, data []byte) (AssetMeta, error) {
	if ctx != nil && ctx.Err() != nil {
		return AssetMeta{}, ctx.Err()
	}
	meta, ext, err := inspectPayload(filename, data)
	if err != nil {
		return AssetMeta{}, err
	}
	metaPath, err := s.safeAssetPath(meta.AssetID, ".meta.json")
	if err != nil {
		return AssetMeta{}, err
	}
	blobPath, err := s.safeAssetPath(meta.AssetID, ext)
	if err != nil {
		return AssetMeta{}, err
	}

	s.mu.RLock()
	existing, _, statErr := s.statLocked(meta.AssetID)
	s.mu.RUnlock()
	if statErr == nil && existing.SHA256 == meta.SHA256 {
		existing.Filename = meta.Filename
		return existing, nil
	}

	if err := os.MkdirAll(s.dir, 0o700); err != nil {
		return AssetMeta{}, errors.New("staging: ensure store directory failed")
	}
	encodedMeta, err := json.Marshal(meta)
	if err != nil {
		return AssetMeta{}, errors.New("staging: encode asset metadata failed")
	}
	tmpBlob, err := writeSyncedTempFile(s.dir, data)
	if err != nil {
		return AssetMeta{}, err
	}
	removeBlob := true
	defer func() {
		if removeBlob {
			_ = os.Remove(tmpBlob)
		}
	}()
	tmpMeta, err := writeSyncedTempFile(s.dir, append(encodedMeta, '\n'))
	if err != nil {
		return AssetMeta{}, err
	}
	removeMeta := true
	defer func() {
		if removeMeta {
			_ = os.Remove(tmpMeta)
		}
	}()

	s.mu.Lock()
	defer s.mu.Unlock()

	if existing, _, err := s.statLocked(meta.AssetID); err == nil && existing.SHA256 == meta.SHA256 {
		existing.Filename = meta.Filename
		return existing, nil
	}
	if err := ensureOverwriteAllowed(blobPath); err != nil {
		return AssetMeta{}, err
	}
	if err := ensureOverwriteAllowed(metaPath); err != nil {
		return AssetMeta{}, err
	}
	if err := os.Rename(tmpBlob, blobPath); err != nil {
		return AssetMeta{}, errors.New("staging: atomic rename payload failed")
	}
	removeBlob = false
	if err := os.Rename(tmpMeta, metaPath); err != nil {
		_ = os.Remove(blobPath)
		return AssetMeta{}, errors.New("staging: atomic rename metadata failed")
	}
	removeMeta = false
	if dirFD, err := os.Open(s.dir); err == nil {
		_ = dirFD.Sync()
		_ = dirFD.Close()
	}
	return meta, nil
}

func (s *FileAssetStore) Stat(ctx context.Context, assetID string) (AssetMeta, error) {
	if err := validateLookup(ctx, assetID); err != nil {
		return AssetMeta{}, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	meta, _, err := s.statLocked(assetID)
	return meta, err
}

func (s *FileAssetStore) Load(ctx context.Context, assetID string) (AssetData, error) {
	if err := validateLookup(ctx, assetID); err != nil {
		return AssetData{}, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()

	meta, blobPath, err := s.statLocked(assetID)
	if err != nil {
		return AssetData{}, err
	}
	raw, err := readRegularAssetFile(blobPath, assetID)
	if err != nil {
		return AssetData{}, err
	}
	sum := sha256.Sum256(raw)
	if int64(len(raw)) != meta.SizeBytes || hex.EncodeToString(sum[:]) != meta.SHA256 {
		return AssetData{}, fmt.Errorf("staging: corrupt asset payload for %s", assetID)
	}
	return AssetData{Meta: meta, Data: raw}, nil
}

func (s *FileAssetStore) statLocked(assetID string) (AssetMeta, string, error) {
	metaPath, err := s.safeAssetPath(assetID, ".meta.json")
	if err != nil {
		return AssetMeta{}, "", err
	}
	rawMeta, err := readRegularAssetFile(metaPath, assetID)
	if err != nil {
		return AssetMeta{}, "", err
	}
	var meta AssetMeta
	if err := json.Unmarshal(rawMeta, &meta); err != nil {
		return AssetMeta{}, "", errors.New("staging: decode asset metadata failed")
	}
	spec, ok := allowedMimes[meta.MimeType]
	if !ok {
		return AssetMeta{}, "", ErrUnsupportedFormat
	}
	if len(meta.SHA256) != sha256.Size*2 || meta.AssetID != assetID || AssetIDPrefix+meta.SHA256[:assetIDHexLength] != assetID {
		return AssetMeta{}, "", fmt.Errorf("staging: metadata integrity mismatch for %s", assetID)
	}
	blobPath, err := s.safeAssetPath(assetID, spec.ext)
	if err != nil {
		return AssetMeta{}, "", err
	}
	info, err := os.Lstat(blobPath)
	if errors.Is(err, os.ErrNotExist) {
		return AssetMeta{}, "", fmt.Errorf("%w: %s", ErrAssetNotFound, assetID)
	}
	if err != nil || !info.Mode().IsRegular() || info.Size() != meta.SizeBytes {
		return AssetMeta{}, "", fmt.Errorf("staging: invalid asset file for %s", assetID)
	}
	return meta, blobPath, nil
}

func (s *FileAssetStore) safeAssetPath(assetID, suffix string) (string, error) {
	leaf := assetID + suffix
	if !IsValidAssetID(assetID) || suffix == "" || strings.ContainsAny(leaf, `/\`) {
		return "", fmt.Errorf("%w: %q", ErrInvalidAssetID, assetID)
	}
	full := filepath.Join(s.dir, leaf)
	rel, err := filepath.Rel(s.dir, full)
	if filepath.Dir(full) != s.dir || err != nil || rel == "." || rel == ".." ||
		strings.HasPrefix(rel, ".."+string(os.PathSeparator)) || filepath.IsAbs(rel) {
		return "", fmt.Errorf("%w: %q", ErrInvalidAssetID, assetID)
	}
	return full, nil
}

func readRegularAssetFile(filePath, assetID string) ([]byte, error) {
	info, err := os.Lstat(filePath)
	if errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("%w: %s", ErrAssetNotFound, assetID)
	}
	if err != nil || !info.Mode().IsRegular() {
		return nil, fmt.Errorf("staging: invalid regular file %s", filepath.Base(filePath))
	}
	return os.ReadFile(filePath)
}

func ensureOverwriteAllowed(destPath string) error {
	if info, err := os.Lstat(destPath); err == nil && !info.Mode().IsRegular() {
		return fmt.Errorf("staging: refusing to overwrite non-regular file %s", filepath.Base(destPath))
	}
	return nil
}

func writeSyncedTempFile(dir string, content []byte) (string, error) {
	tmpFile, err := os.CreateTemp(dir, ".difflo-staging-*.tmp")
	if err != nil {
		return "", errors.New("staging: create temp file failed")
	}
	tmpPath := tmpFile.Name()
	fail := func(msg string) (string, error) {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
		return "", errors.New(msg)
	}
	if err := tmpFile.Chmod(0o600); err != nil {
		return fail("staging: chmod temp file failed")
	}
	if _, err := tmpFile.Write(content); err != nil {
		return fail("staging: write temp file failed")
	}
	if err := tmpFile.Sync(); err != nil {
		return fail("staging: sync temp file failed")
	}
	if err := tmpFile.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return "", errors.New("staging: close temp file failed")
	}
	return tmpPath, nil
}

var (
	_ AssetStore = (*MemoryAssetStore)(nil)
	_ AssetStore = (*FileAssetStore)(nil)
)
