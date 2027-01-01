package flow

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/HuangYuChuh/difflo/internal/staging"
)

const defaultRefUploadConcurrency = 6

type refCacheKey struct {
	accountID   string
	projectID   string
	assetSHA256 string
}

type refUploadFlight struct {
	done    chan struct{}
	mediaID string
	err     error
}

type refMediaCache struct {
	journal *Journal

	mu       sync.RWMutex
	mem      map[refCacheKey]string
	inflight map[refCacheKey]*refUploadFlight
}

func newRefMediaCache(journal *Journal) *refMediaCache {
	return &refMediaCache{
		journal:  journal,
		mem:      make(map[refCacheKey]string),
		inflight: make(map[refCacheKey]*refUploadFlight),
	}
}

func (c *refMediaCache) get(ctx context.Context, key refCacheKey) (string, bool, error) {
	c.mu.RLock()
	if mediaID, ok := c.mem[key]; ok {
		c.mu.RUnlock()
		return mediaID, true, nil
	}
	c.mu.RUnlock()

	if c.journal == nil {
		return "", false, nil
	}
	mediaID, found, err := c.journal.GetRefMediaID(ctx, key.accountID, key.projectID, key.assetSHA256)
	if err != nil {
		return "", false, err
	}
	if !found {
		return "", false, nil
	}
	c.mu.Lock()
	c.mem[key] = mediaID
	c.mu.Unlock()
	return mediaID, true, nil
}

func (c *refMediaCache) set(ctx context.Context, key refCacheKey, mediaID string) error {
	c.mu.Lock()
	c.mem[key] = mediaID
	c.mu.Unlock()

	if c.journal == nil {
		return nil
	}
	return c.journal.SaveRefMediaID(ctx, key.accountID, key.projectID, key.assetSHA256, mediaID)
}

func (c *refMediaCache) doSingleflight(ctx context.Context, key refCacheKey, fn func(context.Context) (string, error)) (string, error) {
	c.mu.Lock()
	if mediaID, ok := c.mem[key]; ok {
		c.mu.Unlock()
		return mediaID, nil
	}
	if existing, ok := c.inflight[key]; ok {
		c.mu.Unlock()
		select {
		case <-existing.done:
			return existing.mediaID, existing.err
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	flight := &refUploadFlight{done: make(chan struct{})}
	c.inflight[key] = flight
	c.mu.Unlock()

	var (
		mediaID string
		err     error
	)
	defer func() {
		c.mu.Lock()
		delete(c.inflight, key)
		if err == nil && mediaID != "" {
			c.mem[key] = mediaID
		}
		flight.mediaID = mediaID
		flight.err = err
		close(flight.done)
		c.mu.Unlock()
	}()

	mediaID, err = fn(ctx)
	return mediaID, err
}

// GetRefMediaID reads a cached uploaded reference mediaID from SQLite.
func (j *Journal) GetRefMediaID(ctx context.Context, accountID, projectID, assetSHA256 string) (string, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	cleanAccount := strings.TrimSpace(accountID)
	cleanProject := strings.TrimSpace(projectID)
	cleanSHA := strings.ToLower(strings.TrimSpace(assetSHA256))
	if cleanAccount == "" || cleanProject == "" || cleanSHA == "" {
		return "", false, fmt.Errorf("%w: account_id, project_id, and asset_sha256 must not be empty", ErrInvalidParameter)
	}
	var mediaID string
	err := j.db.QueryRowContext(
		ctx,
		`SELECT media_id FROM flow_ref_media_cache WHERE account_id=? AND project_id=? AND asset_sha256=?`,
		cleanAccount, cleanProject, cleanSHA,
	).Scan(&mediaID)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return mediaID, true, nil
}

// SaveRefMediaID upserts a cached uploaded reference mediaID into SQLite.
func (j *Journal) SaveRefMediaID(ctx context.Context, accountID, projectID, assetSHA256, mediaID string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	cleanAccount := strings.TrimSpace(accountID)
	cleanProject := strings.TrimSpace(projectID)
	cleanSHA := strings.ToLower(strings.TrimSpace(assetSHA256))
	cleanMedia := strings.TrimSpace(mediaID)
	if cleanAccount == "" || cleanProject == "" || cleanSHA == "" || cleanMedia == "" {
		return fmt.Errorf("%w: account_id, project_id, asset_sha256, and media_id must not be empty", ErrInvalidParameter)
	}

	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), journalWriteTimeout)
	defer cancel()

	now := time.Now().UnixMilli()
	tx, err := j.db.BeginTx(writeCtx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(writeCtx, `
		INSERT INTO flow_ref_media_cache (account_id, project_id, asset_sha256, media_id, created_ms, updated_ms)
		VALUES (?, ?, ?, ?, ?, ?)
		ON CONFLICT(account_id, project_id, asset_sha256) DO UPDATE SET
			media_id=excluded.media_id,
			updated_ms=excluded.updated_ms`,
		cleanAccount, cleanProject, cleanSHA, cleanMedia, now, now,
	); err != nil {
		return err
	}
	return tx.Commit()
}

func computeAssetSHA256(asset staging.AssetData) string {
	if sha := strings.ToLower(strings.TrimSpace(asset.Meta.SHA256)); sha != "" {
		return sha
	}
	sum := sha256.Sum256(asset.Data)
	return hex.EncodeToString(sum[:])
}

func (a *Adapter) uploadReferenceImages(
	ctx context.Context,
	accountID string,
	acc accountRuntime,
	projectID string,
	assetIDs []string,
	secretsMu *sync.Mutex,
	allSecrets *[]string,
) ([]string, error) {
	if len(assetIDs) == 0 {
		return nil, nil
	}
	if a.assets == nil {
		return nil, fmt.Errorf("%w: asset store is not configured", ErrInvalidParameter)
	}

	if a.refCache == nil {
		a.refCache = newRefMediaCache(a.journal)
	}

	idxToSHA := make([]string, len(assetIDs))
	assetBySHA := make(map[string]staging.AssetData, len(assetIDs))
	loadedByID := make(map[string]string, len(assetIDs))
	uniqueSHAs := make([]string, 0, len(assetIDs))

	for i, assetID := range assetIDs {
		if sha, exists := loadedByID[assetID]; exists {
			idxToSHA[i] = sha
			continue
		}
		assetData, loadErr := a.assets.Load(ctx, assetID)
		if loadErr != nil {
			if isStagingValidationError(loadErr) {
				return nil, fmt.Errorf("%w: %w", ErrInvalidParameter, loadErr)
			}
			return nil, loadErr
		}
		sha := computeAssetSHA256(assetData)
		loadedByID[assetID] = sha
		idxToSHA[i] = sha
		if _, seen := assetBySHA[sha]; !seen {
			assetBySHA[sha] = assetData
			uniqueSHAs = append(uniqueSHAs, sha)
		}
	}

	mediaBySHA := make(map[string]string, len(uniqueSHAs))
	misses := make([]string, 0, len(uniqueSHAs))
	for _, sha := range uniqueSHAs {
		key := refCacheKey{accountID: accountID, projectID: projectID, assetSHA256: sha}
		cachedMediaID, found, err := a.refCache.get(ctx, key)
		if err != nil {
			return nil, err
		}
		if found {
			mediaBySHA[sha] = cachedMediaID
			continue
		}
		misses = append(misses, sha)
	}

	if len(misses) > 0 {
		maxWorkers := a.maxRefUploadConcurrency
		if maxWorkers <= 0 {
			maxWorkers = defaultRefUploadConcurrency
		}
		if maxWorkers > len(misses) {
			maxWorkers = len(misses)
		}

		subCtx, cancel := context.WithCancel(ctx)
		defer cancel()

		jobs := make(chan string, len(misses))
		for _, sha := range misses {
			jobs <- sha
		}
		close(jobs)

		var (
			wg       sync.WaitGroup
			resMu    sync.Mutex
			firstErr error
		)
		recordErr := func(err error) {
			resMu.Lock()
			if firstErr == nil {
				firstErr = err
				cancel()
			}
			resMu.Unlock()
		}

		for w := 0; w < maxWorkers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for sha := range jobs {
					if subCtx.Err() != nil {
						recordErr(subCtx.Err())
						return
					}
					assetData := assetBySHA[sha]
					key := refCacheKey{accountID: accountID, projectID: projectID, assetSHA256: sha}
					mediaID, err := a.refCache.doSingleflight(subCtx, key, func(flightCtx context.Context) (string, error) {
						if cached, found, getErr := a.refCache.get(flightCtx, key); getErr != nil {
							return "", getErr
						} else if found {
							return cached, nil
						}
						upMediaID, upErr := a.uploadSingleRefWithRetry(flightCtx, accountID, acc, projectID, assetData, secretsMu, allSecrets)
						if upErr != nil {
							return "", upErr
						}
						if saveErr := a.refCache.set(flightCtx, key, upMediaID); saveErr != nil {
							return "", saveErr
						}
						return upMediaID, nil
					})
					if err != nil {
						recordErr(err)
						return
					}
					resMu.Lock()
					mediaBySHA[sha] = mediaID
					resMu.Unlock()
				}
			}()
		}
		wg.Wait()
		if firstErr != nil {
			return nil, firstErr
		}
	}

	uploadedMediaIDs := make([]string, len(assetIDs))
	for i, sha := range idxToSHA {
		uploadedMediaIDs[i] = mediaBySHA[sha]
	}
	return uploadedMediaIDs, nil
}

func (a *Adapter) uploadSingleRefWithRetry(
	ctx context.Context,
	accountID string,
	acc accountRuntime,
	projectID string,
	assetData staging.AssetData,
	secretsMu *sync.Mutex,
	allSecrets *[]string,
) (string, error) {
	capReq := CaptchaRequest{
		WebsiteURL: DefaultBaseURL + "/project/" + projectID,
		WebsiteKey: DefaultRecaptchaSiteKey,
		PageAction: UploadImageAction,
		HTTPClient: acc.captchaClient,
	}
	return retryOnCaptchaRejection(ctx, a.captcha, capReq, secretsMu, allSecrets, func(upSol CaptchaSolution) (string, error) {
		secrets := snapshotSecretsLocked(secretsMu, allSecrets)
		return a.client.UploadImage(
			ctx,
			accountID,
			acc.baseURL,
			acc.cfg.VaultKey,
			acc.httpClient,
			projectID,
			assetData,
			upSol,
			secrets...,
		)
	})
}
