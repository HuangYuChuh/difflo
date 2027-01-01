package ledger

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/HuangYuChuh/difflo/internal/vault"
)

func formatAutoDisableReason(immediateDisable bool, consecutive int, rawReason string) string {
	clean := strings.TrimSpace(vault.Redact(rawReason))
	if immediateDisable {
		if clean == "" {
			return "auto-disabled on rate limit (429)"
		}
		if strings.HasPrefix(strings.ToLower(clean), "auto-disabled") {
			return clean
		}
		return fmt.Sprintf("auto-disabled on rate limit (429): %s", clean)
	}
	if clean == "" {
		return fmt.Sprintf("auto-disabled after %d consecutive failures", consecutive)
	}
	if strings.HasPrefix(strings.ToLower(clean), "auto-disabled") {
		return clean
	}
	return fmt.Sprintf("auto-disabled after %d consecutive failures: %s", consecutive, clean)
}

func formatManualDisableReason(rawReason string) string {
	clean := strings.TrimSpace(vault.Redact(rawReason))
	if clean == "" {
		return "manually disabled"
	}
	return clean
}

// RecordAccountFailure 累加连续失败次数；达到 3 次或命中 429（immediateDisable=true）时自动禁用账号并记录脱敏原因。
func (l *MemoryLedger) RecordAccountFailure(
	ctx context.Context,
	accountID string,
	immediateDisable bool,
	reason string,
) (int, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	cleanID := strings.TrimSpace(accountID)
	if cleanID == "" {
		return 0, false, fmt.Errorf("%w: accountID must not be empty", ErrInvalidArgument)
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	accRec, ok := l.accounts[cleanID]
	if !ok {
		return 0, false, fmt.Errorf("%w: %q", ErrAccountNotFound, accountID)
	}

	accRec.state.ConsecutiveFailures++
	count := accRec.state.ConsecutiveFailures
	shouldDisable := immediateDisable || count >= DefaultAutoDisableFailureThreshold
	if shouldDisable {
		accRec.state.Enabled = false
		accRec.state.DisabledReason = formatAutoDisableReason(immediateDisable, count, reason)
	}
	accRec.mutationEpoch++
	return count, !accRec.state.Enabled, nil
}

// ResetAccountFailures 在任务成功后将账号连续失败计数清零。
func (l *MemoryLedger) ResetAccountFailures(ctx context.Context, accountID string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	cleanID := strings.TrimSpace(accountID)
	if cleanID == "" {
		return fmt.Errorf("%w: accountID must not be empty", ErrInvalidArgument)
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	accRec, ok := l.accounts[cleanID]
	if !ok {
		return fmt.Errorf("%w: %q", ErrAccountNotFound, accountID)
	}
	if accRec.state.ConsecutiveFailures != 0 {
		accRec.state.ConsecutiveFailures = 0
		accRec.mutationEpoch++
	}
	return nil
}

// DisableAccount 禁用指定账号并写入已脱敏的停用原因。
func (l *MemoryLedger) DisableAccount(ctx context.Context, accountID string, reason string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	cleanID := strings.TrimSpace(accountID)
	if cleanID == "" {
		return fmt.Errorf("%w: accountID must not be empty", ErrInvalidArgument)
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	accRec, ok := l.accounts[cleanID]
	if !ok {
		return fmt.Errorf("%w: %q", ErrAccountNotFound, accountID)
	}
	accRec.state.Enabled = false
	accRec.state.DisabledReason = formatManualDisableReason(reason)
	accRec.mutationEpoch++
	return nil
}

// EnableAccount 手动重新启用账号，清空停用原因、连续失败计数及残留冷却与探针标记。
func (l *MemoryLedger) EnableAccount(ctx context.Context, accountID string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	cleanID := strings.TrimSpace(accountID)
	if cleanID == "" {
		return fmt.Errorf("%w: accountID must not be empty", ErrInvalidArgument)
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	accRec, ok := l.accounts[cleanID]
	if !ok {
		return fmt.Errorf("%w: %q", ErrAccountNotFound, accountID)
	}
	accRec.state.Enabled = true
	accRec.state.DisabledReason = ""
	accRec.state.ConsecutiveFailures = 0
	accRec.state.Health.CooldownUntil = nil
	accRec.state.Health.RequiresProbe = false
	accRec.cooldownReason = ""
	accRec.mutationEpoch++
	return nil
}

// RecordAccountFailure 在 SQLite 写事务中原子累加连续失败计数并在达到阈值或命中 429 时自动禁用账号。
func (l *SQLiteLedger) RecordAccountFailure(
	ctx context.Context,
	accountID string,
	immediateDisable bool,
	reason string,
) (int, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	cleanID := strings.TrimSpace(accountID)
	if cleanID == "" {
		return 0, false, fmt.Errorf("%w: accountID must not be empty", ErrInvalidArgument)
	}

	var (
		nextCount int
		disabled  bool
	)
	err := l.withImmediateTx(ctx, func(conn *sql.Conn) error {
		var (
			enabledInt int
			prevCount  int
			prevReason string
		)
		qErr := conn.QueryRowContext(
			ctx,
			`SELECT enabled, consecutive_failures, disabled_reason FROM accounts WHERE id = ?`,
			cleanID,
		).Scan(&enabledInt, &prevCount, &prevReason)
		if errors.Is(qErr, sql.ErrNoRows) {
			return fmt.Errorf("%w: %q", ErrAccountNotFound, accountID)
		}
		if qErr != nil {
			return fmt.Errorf("ledger: select account failure state: %w", qErr)
		}

		nextCount = max(0, prevCount) + 1
		nextEnabled := enabledInt != 0
		nextReason := prevReason
		if immediateDisable || nextCount >= DefaultAutoDisableFailureThreshold {
			nextEnabled = false
			nextReason = formatAutoDisableReason(immediateDisable, nextCount, reason)
		}

		if _, err := conn.ExecContext(
			ctx,
			`UPDATE accounts
			 SET enabled = ?, disabled_reason = ?, consecutive_failures = ?, mutation_epoch = mutation_epoch + 1
			 WHERE id = ?`,
			boolToInt(nextEnabled),
			nextReason,
			nextCount,
			cleanID,
		); err != nil {
			return fmt.Errorf("ledger: update account failure state: %w", err)
		}
		disabled = !nextEnabled
		return nil
	})
	if err != nil {
		return 0, false, err
	}
	return nextCount, disabled, nil
}

// ResetAccountFailures 在 SQLite 写事务中将账号连续失败计数清零。
func (l *SQLiteLedger) ResetAccountFailures(ctx context.Context, accountID string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	cleanID := strings.TrimSpace(accountID)
	if cleanID == "" {
		return fmt.Errorf("%w: accountID must not be empty", ErrInvalidArgument)
	}

	return l.withImmediateTx(ctx, func(conn *sql.Conn) error {
		var prevCount int
		qErr := conn.QueryRowContext(ctx, `SELECT consecutive_failures FROM accounts WHERE id = ?`, cleanID).Scan(&prevCount)
		if errors.Is(qErr, sql.ErrNoRows) {
			return fmt.Errorf("%w: %q", ErrAccountNotFound, accountID)
		}
		if qErr != nil {
			return fmt.Errorf("ledger: query consecutive_failures: %w", qErr)
		}
		if prevCount == 0 {
			return nil
		}
		if _, err := conn.ExecContext(
			ctx,
			`UPDATE accounts SET consecutive_failures = 0, mutation_epoch = mutation_epoch + 1 WHERE id = ?`,
			cleanID,
		); err != nil {
			return fmt.Errorf("ledger: reset consecutive_failures: %w", err)
		}
		return nil
	})
}

// DisableAccount 在 SQLite 写事务中禁用账号并持久化脱敏停用原因。
func (l *SQLiteLedger) DisableAccount(ctx context.Context, accountID string, reason string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	cleanID := strings.TrimSpace(accountID)
	if cleanID == "" {
		return fmt.Errorf("%w: accountID must not be empty", ErrInvalidArgument)
	}

	return l.withImmediateTx(ctx, func(conn *sql.Conn) error {
		res, err := conn.ExecContext(
			ctx,
			`UPDATE accounts
			 SET enabled = 0, disabled_reason = ?, mutation_epoch = mutation_epoch + 1
			 WHERE id = ?`,
			formatManualDisableReason(reason),
			cleanID,
		)
		if err != nil {
			return fmt.Errorf("ledger: disable account: %w", err)
		}
		affected, err := res.RowsAffected()
		if err != nil {
			return fmt.Errorf("ledger: check disable rows affected: %w", err)
		}
		if affected == 0 {
			return fmt.Errorf("%w: %q", ErrAccountNotFound, accountID)
		}
		return nil
	})
}

// EnableAccount 在 SQLite 写事务中重新启用账号，清除停用原因、失败计数、冷却截止时间与探针标记。
func (l *SQLiteLedger) EnableAccount(ctx context.Context, accountID string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	cleanID := strings.TrimSpace(accountID)
	if cleanID == "" {
		return fmt.Errorf("%w: accountID must not be empty", ErrInvalidArgument)
	}

	return l.withImmediateTx(ctx, func(conn *sql.Conn) error {
		res, err := conn.ExecContext(
			ctx,
			`UPDATE accounts
			 SET enabled = 1, disabled_reason = '', consecutive_failures = 0,
			     cooldown_until_sec = NULL, cooldown_until_nsec = NULL,
			     requires_probe = 0, cooldown_reason = '',
			     mutation_epoch = mutation_epoch + 1
			 WHERE id = ?`,
			cleanID,
		)
		if err != nil {
			return fmt.Errorf("ledger: enable account: %w", err)
		}
		affected, err := res.RowsAffected()
		if err != nil {
			return fmt.Errorf("ledger: check enable rows affected: %w", err)
		}
		if affected == 0 {
			return fmt.Errorf("%w: %q", ErrAccountNotFound, accountID)
		}
		return nil
	})
}
