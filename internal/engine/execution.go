package engine

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"

	"github.com/gofrs/flock"
)

var ErrExecutionClaimed = errors.New("engine: another service owns this job database")

// ClaimExecution 在注册账号和恢复任务前锁定数据库的实际路径。查账和诊断不申请执行权。
func (e *Engine) ClaimExecution(ctx context.Context) error {
	e.submitMu.Lock()
	defer e.submitMu.Unlock()
	return e.claimLocked(ctx)
}

func (e *Engine) claimLocked(ctx context.Context) error {
	if e.isClosed() {
		return ErrEngineClosed
	}
	store, ok := e.cfg.Store.(*SQLiteJobStore)
	if !ok || e.execution != nil {
		return nil
	}
	return e.lockDatabase(ctx, store)
}

func (e *Engine) lockDatabase(ctx context.Context, store *SQLiteJobStore) error {
	var path string
	err := store.db.QueryRowContext(ctx, "SELECT file FROM pragma_database_list WHERE name = 'main'").Scan(&path)
	if err != nil {
		return fmt.Errorf("engine: resolve job database: %w", err)
	}
	if path == "" {
		return nil
	}
	path, err = filepath.EvalSymlinks(path)
	if err != nil {
		return fmt.Errorf("engine: resolve job database path: %w", err)
	}
	lock := flock.New(path + ".executor.lock")
	ok, err := lock.TryLock()
	if err != nil {
		return fmt.Errorf("engine: claim job database: %w", err)
	}
	if !ok {
		return ErrExecutionClaimed
	}
	e.execution = lock
	return nil
}
