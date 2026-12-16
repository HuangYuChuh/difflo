package staging

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	"image/color"
	"image/png"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"
)

func makeGCPNG(t *testing.T, width, height int, seed uint8) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, width, height))
	for y := 0; y < height; y++ {
		for x := 0; x < width; x++ {
			img.Set(x, y, color.RGBA{
				R: seed + uint8(x*7),
				G: seed + uint8(y*11),
				B: seed ^ uint8(x+y),
				A: 255,
			})
		}
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatalf("encode png: %v", err)
	}
	return buf.Bytes()
}

func setAssetCreatedAtForTest(t *testing.T, store AssetStore, assetID string, createdAt time.Time) {
	t.Helper()
	switch st := store.(type) {
	case *MemoryAssetStore:
		st.mu.Lock()
		defer st.mu.Unlock()
		entry, ok := st.entries[assetID]
		if !ok {
			t.Fatalf("missing memory asset %s", assetID)
		}
		entry.Meta.CreatedAt = createdAt.UTC()
		st.entries[assetID] = entry
	case *FileAssetStore:
		metaPath, err := st.safeAssetPath(assetID, ".meta.json")
		if err != nil {
			t.Fatalf("safeAssetPath: %v", err)
		}
		raw, err := os.ReadFile(metaPath)
		if err != nil {
			t.Fatalf("read meta %s: %v", metaPath, err)
		}
		var meta AssetMeta
		if err := json.Unmarshal(raw, &meta); err != nil {
			t.Fatalf("unmarshal meta: %v", err)
		}
		meta.CreatedAt = createdAt.UTC()
		encoded, err := json.Marshal(meta)
		if err != nil {
			t.Fatalf("marshal meta: %v", err)
		}
		if err := os.WriteFile(metaPath, append(encoded, '\n'), 0o600); err != nil {
			t.Fatalf("write meta: %v", err)
		}
	default:
		t.Fatalf("unsupported store type %T", store)
	}
}

func runPruneSuite(t *testing.T, newStore func(t *testing.T) (PrunableAssetStore, AssetStore)) {
	t.Helper()

	t.Run("max_age_prunes_strictly_expired_and_keeps_boundary", func(t *testing.T) {
		ctx := context.Background()
		pruner, store := newStore(t)

		dOld := makeGCPNG(t, 12, 12, 1)
		dBoundary := makeGCPNG(t, 12, 12, 2)
		dFresh := makeGCPNG(t, 12, 12, 3)

		mOld, err := store.Save(ctx, "old.png", MimePNG, dOld)
		if err != nil {
			t.Fatalf("save old: %v", err)
		}
		mBoundary, err := store.Save(ctx, "boundary.png", MimePNG, dBoundary)
		if err != nil {
			t.Fatalf("save boundary: %v", err)
		}
		mFresh, err := store.Save(ctx, "fresh.png", MimePNG, dFresh)
		if err != nil {
			t.Fatalf("save fresh: %v", err)
		}

		now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
		setAssetCreatedAtForTest(t, store, mOld.AssetID, now.Add(-2*time.Hour-time.Second))
		setAssetCreatedAtForTest(t, store, mBoundary.AssetID, now.Add(-2*time.Hour))
		setAssetCreatedAtForTest(t, store, mFresh.AssetID, now.Add(-30*time.Minute))

		res, err := pruner.Prune(ctx, now, PrunePolicy{MaxAge: 2 * time.Hour})
		if err != nil {
			t.Fatalf("Prune: %v", err)
		}
		if res.DeletedCount != 1 || res.FreedBytes != mOld.SizeBytes {
			t.Fatalf("unexpected deleted stats: %+v (want count=1 bytes=%d)", res, mOld.SizeBytes)
		}
		wantRemaining := mBoundary.SizeBytes + mFresh.SizeBytes
		if res.RemainingCount != 2 || res.RemainingBytes != wantRemaining {
			t.Fatalf("unexpected remaining stats: %+v (want count=2 bytes=%d)", res, wantRemaining)
		}

		if _, err := store.Load(ctx, mOld.AssetID); !errors.Is(err, ErrAssetNotFound) {
			t.Fatalf("expected old asset deleted, got err=%v", err)
		}
		if _, err := store.Load(ctx, mBoundary.AssetID); err != nil {
			t.Fatalf("expected boundary asset retained, got err=%v", err)
		}
		if _, err := store.Load(ctx, mFresh.AssetID); err != nil {
			t.Fatalf("expected fresh asset retained, got err=%v", err)
		}

		if fs, ok := store.(*FileAssetStore); ok {
			if _, err := os.Stat(filepath.Join(fs.BaseDir(), mOld.AssetID+".png")); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("expected old blob file removed, got err=%v", err)
			}
			if _, err := os.Stat(filepath.Join(fs.BaseDir(), mOld.AssetID+".meta.json")); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("expected old meta file removed, got err=%v", err)
			}
		}
	})

	t.Run("max_total_bytes_evicts_oldest_and_tiebreaks_by_asset_id", func(t *testing.T) {
		ctx := context.Background()
		pruner, store := newStore(t)

		var metas []AssetMeta
		for i := 0; i < 4; i++ {
			m, err := store.Save(ctx, fmt.Sprintf("img_%d.png", i), MimePNG, makeGCPNG(t, 16, 16, uint8(10+i*13)))
			if err != nil {
				t.Fatalf("save %d: %v", i, err)
			}
			metas = append(metas, m)
		}

		now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
		// Two assets share the exact oldest timestamp; two are newer.
		sameOld := now.Add(-10 * time.Minute)
		setAssetCreatedAtForTest(t, store, metas[0].AssetID, sameOld)
		setAssetCreatedAtForTest(t, store, metas[1].AssetID, sameOld)
		setAssetCreatedAtForTest(t, store, metas[2].AssetID, now.Add(-5*time.Minute))
		setAssetCreatedAtForTest(t, store, metas[3].AssetID, now.Add(-1*time.Minute))

		// Identify lexicographically smaller vs larger of the two oldest assets.
		oldestPair := []AssetMeta{metas[0], metas[1]}
		slices.SortFunc(oldestPair, func(a, b AssetMeta) int {
			if a.AssetID < b.AssetID {
				return -1
			}
			if a.AssetID > b.AssetID {
				return 1
			}
			return 0
		})
		smallerOld := oldestPair[0]
		largerOld := oldestPair[1]

		// Cap total bytes so that exactly 1 asset (the smallest AssetID among the oldest) must be evicted.
		totalAll := metas[0].SizeBytes + metas[1].SizeBytes + metas[2].SizeBytes + metas[3].SizeBytes
		capBytes := totalAll - smallerOld.SizeBytes

		res, err := pruner.Prune(ctx, now, PrunePolicy{MaxTotalBytes: capBytes})
		if err != nil {
			t.Fatalf("Prune: %v", err)
		}
		if res.DeletedCount != 1 || res.FreedBytes != smallerOld.SizeBytes {
			t.Fatalf("unexpected prune result: %+v (want deleted=1 freed=%d)", res, smallerOld.SizeBytes)
		}
		if res.RemainingCount != 3 || res.RemainingBytes != capBytes {
			t.Fatalf("unexpected remaining result: %+v (want count=3 bytes=%d)", res, capBytes)
		}

		if _, err := store.Load(ctx, smallerOld.AssetID); !errors.Is(err, ErrAssetNotFound) {
			t.Fatalf("expected smaller AssetID %s evicted first, got err=%v", smallerOld.AssetID, err)
		}
		if _, err := store.Load(ctx, largerOld.AssetID); err != nil {
			t.Fatalf("expected larger AssetID %s retained, got err=%v", largerOld.AssetID, err)
		}
		if _, err := store.Load(ctx, metas[2].AssetID); err != nil {
			t.Fatalf("expected newer asset retained, got err=%v", err)
		}
		if _, err := store.Load(ctx, metas[3].AssetID); err != nil {
			t.Fatalf("expected newest asset retained, got err=%v", err)
		}
	})

	t.Run("zero_and_negative_limits_do_not_delete", func(t *testing.T) {
		ctx := context.Background()
		pruner, store := newStore(t)

		m, err := store.Save(ctx, "keep.png", MimePNG, makeGCPNG(t, 8, 8, 99))
		if err != nil {
			t.Fatalf("save: %v", err)
		}
		res, err := pruner.Prune(ctx, time.Now().Add(365*24*time.Hour), PrunePolicy{MaxAge: -1, MaxTotalBytes: 0})
		if err != nil {
			t.Fatalf("Prune: %v", err)
		}
		if res.DeletedCount != 0 || res.FreedBytes != 0 || res.RemainingCount != 1 || res.RemainingBytes != m.SizeBytes {
			t.Fatalf("unexpected no-op prune result: %+v", res)
		}
	})

	t.Run("canceled_context_returns_error", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		pruner, _ := newStore(t)
		if _, err := pruner.Prune(ctx, time.Now(), PrunePolicy{MaxAge: time.Minute}); !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	})

	t.Run("concurrent_save_load_prune_is_race_free", func(t *testing.T) {
		ctx := context.Background()
		pruner, store := newStore(t)

		var wg sync.WaitGroup
		for w := 0; w < 4; w++ {
			worker := w
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 12; i++ {
					data := makeGCPNG(t, 10, 10, uint8(worker*20+i))
					meta, err := store.Save(ctx, fmt.Sprintf("w%d_%d.png", worker, i), MimePNG, data)
					if err != nil {
						t.Errorf("concurrent Save: %v", err)
						return
					}
					_, err = store.Load(ctx, meta.AssetID)
					if err != nil && !errors.Is(err, ErrAssetNotFound) {
						t.Errorf("concurrent Load: %v", err)
						return
					}
				}
			}()
		}
		for p := 0; p < 3; p++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 10; i++ {
					_, err := pruner.Prune(ctx, time.Now().UTC(), PrunePolicy{
						MaxAge:        5 * time.Millisecond,
						MaxTotalBytes: 512,
					})
					if err != nil {
						t.Errorf("concurrent Prune: %v", err)
						return
					}
					time.Sleep(time.Millisecond)
				}
			}()
		}
		wg.Wait()
	})
}

func TestMemoryAssetStorePrune(t *testing.T) {
	runPruneSuite(t, func(t *testing.T) (PrunableAssetStore, AssetStore) {
		s := NewMemoryAssetStore()
		return s, s
	})
}

func TestFileAssetStorePrune(t *testing.T) {
	runPruneSuite(t, func(t *testing.T) (PrunableAssetStore, AssetStore) {
		s, err := NewFileAssetStore(t.TempDir())
		if err != nil {
			t.Fatalf("NewFileAssetStore: %v", err)
		}
		return s, s
	})
}
