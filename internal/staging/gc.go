package staging

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// PrunePolicy configures automatic retention and disk capacity limits for staged assets.
// Non-positive values disable the corresponding limit.
type PrunePolicy struct {
	MaxAge        time.Duration `json:"max_age"`
	MaxTotalBytes int64         `json:"max_total_bytes"`
}

// Enabled reports whether at least one pruning limit is active.
func (p PrunePolicy) Enabled() bool {
	return p.MaxAge > 0 || p.MaxTotalBytes > 0
}

// PruneResult summarizes assets removed and remaining after a Prune pass.
type PruneResult struct {
	DeletedCount   int   `json:"deleted_count"`
	FreedBytes     int64 `json:"freed_bytes"`
	RemainingCount int   `json:"remaining_count"`
	RemainingBytes int64 `json:"remaining_bytes"`
}

// PrunableAssetStore is implemented by AssetStore backends that support deterministic GC.
type PrunableAssetStore interface {
	Prune(ctx context.Context, now time.Time, policy PrunePolicy) (PruneResult, error)
}

type fileAssetEntry struct {
	meta     AssetMeta
	metaPath string
	blobPath string
}

// Prune removes expired assets first (now.Sub(CreatedAt) > MaxAge), then evicts oldest
// remaining assets (tie-breaking by AssetID) until total bytes <= MaxTotalBytes.
func (s *MemoryAssetStore) Prune(ctx context.Context, now time.Time, policy PrunePolicy) (PruneResult, error) {
	if ctx != nil && ctx.Err() != nil {
		return PruneResult{}, ctx.Err()
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	var (
		result     PruneResult
		survivors  = make([]AssetMeta, 0, len(s.entries))
		totalBytes int64
	)

	for id, entry := range s.entries {
		if policy.MaxAge > 0 && now.Sub(entry.Meta.CreatedAt) > policy.MaxAge {
			delete(s.entries, id)
			result.DeletedCount++
			result.FreedBytes += entry.Meta.SizeBytes
			continue
		}
		survivors = append(survivors, entry.Meta)
		totalBytes += entry.Meta.SizeBytes
	}

	if policy.MaxTotalBytes > 0 && totalBytes > policy.MaxTotalBytes {
		slices.SortFunc(survivors, compareAssetMetaOldestFirst)
		evicted := 0
		for _, meta := range survivors {
			if totalBytes <= policy.MaxTotalBytes {
				break
			}
			delete(s.entries, meta.AssetID)
			totalBytes -= meta.SizeBytes
			result.DeletedCount++
			result.FreedBytes += meta.SizeBytes
			evicted++
		}
		survivors = survivors[evicted:]
	}

	result.RemainingCount = len(survivors)
	result.RemainingBytes = totalBytes
	return result, nil
}

// Prune removes expired assets first (now.Sub(CreatedAt) > MaxAge), then evicts oldest
// remaining assets (tie-breaking by AssetID) until total bytes <= MaxTotalBytes.
func (s *FileAssetStore) Prune(ctx context.Context, now time.Time, policy PrunePolicy) (PruneResult, error) {
	if ctx != nil && ctx.Err() != nil {
		return PruneResult{}, ctx.Err()
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	entries, err := os.ReadDir(s.dir)
	if errors.Is(err, os.ErrNotExist) {
		return PruneResult{}, nil
	}
	if err != nil {
		return PruneResult{}, errors.New("staging: list store directory failed")
	}

	var (
		result     PruneResult
		survivors  = make([]fileAssetEntry, 0, len(entries))
		totalBytes int64
		rmErrs     []error
	)

	for _, de := range entries {
		if ctx != nil && ctx.Err() != nil {
			if result.DeletedCount > 0 {
				syncStoreDir(s.dir)
			}
			return result, ctx.Err()
		}
		if de.IsDir() {
			continue
		}
		name := de.Name()
		if !strings.HasSuffix(name, ".meta.json") {
			continue
		}
		assetID := strings.TrimSuffix(name, ".meta.json")
		if !IsValidAssetID(assetID) {
			continue
		}
		metaPath, err := s.safeAssetPath(assetID, ".meta.json")
		if err != nil {
			continue
		}
		meta, blobPath, err := s.statLocked(assetID)
		if err != nil {
			continue
		}
		if policy.MaxAge > 0 && now.Sub(meta.CreatedAt) > policy.MaxAge {
			if rmErr := removeAssetFiles(blobPath, metaPath); rmErr != nil {
				rmErrs = append(rmErrs, rmErr)
				survivors = append(survivors, fileAssetEntry{
					meta:     meta,
					metaPath: metaPath,
					blobPath: blobPath,
				})
				totalBytes += meta.SizeBytes
				continue
			}
			result.DeletedCount++
			result.FreedBytes += meta.SizeBytes
			continue
		}
		survivors = append(survivors, fileAssetEntry{
			meta:     meta,
			metaPath: metaPath,
			blobPath: blobPath,
		})
		totalBytes += meta.SizeBytes
	}

	if policy.MaxTotalBytes > 0 && totalBytes > policy.MaxTotalBytes {
		slices.SortFunc(survivors, func(a, b fileAssetEntry) int {
			return compareAssetMetaOldestFirst(a.meta, b.meta)
		})
		retained := make([]fileAssetEntry, 0, len(survivors))
		for idx, item := range survivors {
			if totalBytes <= policy.MaxTotalBytes {
				retained = append(retained, survivors[idx:]...)
				break
			}
			if ctx != nil && ctx.Err() != nil {
				retained = append(retained, survivors[idx:]...)
				result.RemainingCount = len(retained)
				result.RemainingBytes = totalBytes
				if result.DeletedCount > 0 {
					syncStoreDir(s.dir)
				}
				return result, errors.Join(append(rmErrs, ctx.Err())...)
			}
			if rmErr := removeAssetFiles(item.blobPath, item.metaPath); rmErr != nil {
				rmErrs = append(rmErrs, rmErr)
				retained = append(retained, item)
				continue
			}
			totalBytes -= item.meta.SizeBytes
			result.DeletedCount++
			result.FreedBytes += item.meta.SizeBytes
		}
		survivors = retained
	}

	if result.DeletedCount > 0 {
		syncStoreDir(s.dir)
	}

	result.RemainingCount = len(survivors)
	result.RemainingBytes = totalBytes
	return result, errors.Join(rmErrs...)
}

func syncStoreDir(dir string) {
	if dirFD, openErr := os.Open(dir); openErr == nil {
		_ = dirFD.Sync()
		_ = dirFD.Close()
	}
}

func compareAssetMetaOldestFirst(a, b AssetMeta) int {
	if !a.CreatedAt.Equal(b.CreatedAt) {
		if a.CreatedAt.Before(b.CreatedAt) {
			return -1
		}
		return 1
	}
	return strings.Compare(a.AssetID, b.AssetID)
}

func removeAssetFiles(blobPath, metaPath string) error {
	if err := os.Remove(blobPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("staging: remove asset payload %s: %w", filepath.Base(blobPath), err)
	}
	if err := os.Remove(metaPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("staging: remove asset metadata %s: %w", filepath.Base(metaPath), err)
	}
	return nil
}

var (
	_ PrunableAssetStore = (*MemoryAssetStore)(nil)
	_ PrunableAssetStore = (*FileAssetStore)(nil)
)
