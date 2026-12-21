package kling

import (
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"time"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

// 用本地提交序号判定余额查询间的重叠，避免依赖系统时间。
const observationSchema = `
CREATE TABLE IF NOT EXISTS kling_credit_observations (
	seq INTEGER PRIMARY KEY,
	trace_id TEXT NOT NULL UNIQUE REFERENCES kling_submit_journal(trace_id) ON DELETE CASCADE,
	region TEXT NOT NULL,
	identity TEXT NOT NULL,
	balance_before REAL CHECK(balance_before >= 0),
	balance_after REAL CHECK(balance_after >= 0),
	concurrent INTEGER NOT NULL DEFAULT 0,
	closed INTEGER NOT NULL DEFAULT 0,
	reason TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_kling_credit_identity ON kling_credit_observations(region, identity, seq);
CREATE INDEX IF NOT EXISTS idx_kling_credit_open ON kling_credit_observations(region, identity) WHERE closed=0;`

type creditObservation struct {
	balanceBefore *float64
	balanceAfter  *float64
	concurrent    bool
	closed        bool
	reason        string
}

type balanceObservation struct {
	balance *float64
	last    int64
	busy    bool
}

// RecoverAccounting 在引擎取得独占执行权后调用。升级时只保留未结束的旧任务，
// 也能关闭上次已保存终态、但进程未及关闭的窗口。
func (p *Provider) RecoverAccounting(ctx context.Context, keys []string) error {
	hashes := make([]string, 0, len(keys))
	complete := true
	for _, key := range keys {
		digest, err := journalDigest(key)
		if err != nil {
			complete = false
			continue
		}
		hashes = append(hashes, hex.EncodeToString(digest[:]))
	}
	active, err := json.Marshal(hashes)
	if err != nil {
		return err
	}
	tx, err := p.journal.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO kling_credit_observations (region,identity,trace_id,reason)
		SELECT region,binding_id,trace_id,? FROM kling_submit_journal
		WHERE binding_id<>'' AND idem_hash IN (SELECT unhex(value) FROM json_each(?))
		ON CONFLICT(trace_id) DO NOTHING`, accountingReasonLegacy, string(active)); err != nil {
		return err
	}
	if complete {
		// 本地终态只结束本次观测，保留提交日志和防重发锁。
		if _, err := tx.ExecContext(ctx, `
			UPDATE kling_credit_observations AS o SET closed=1,
				reason=CASE WHEN o.reason<>'' THEN o.reason
					WHEN j.state='submitted' THEN ? ELSE ? END
			FROM kling_submit_journal AS j
			WHERE o.closed=0 AND j.trace_id=o.trace_id
				AND j.idem_hash NOT IN (SELECT unhex(value) FROM json_each(?))`,
			accountingReasonInterrupted, accountingReasonUncertain, string(active)); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func observationIdentity(account, binding string) string {
	if binding == "" {
		return "unbound:" + account
	}
	return binding
}

// 先读序号再查官方余额。即使上传素材期间其他任务已完成，也能识别其提交。
func (j *SubmitJournal) observe(ctx context.Context, region Region, account, binding string) (balanceObservation, error) {
	id := observationIdentity(account, binding)
	var obs balanceObservation
	err := j.db.QueryRowContext(ctx, `
		SELECT coalesce((SELECT max(seq) FROM kling_credit_observations WHERE region=?1 AND identity=?2),0),
			EXISTS(SELECT 1 FROM kling_credit_observations WHERE region=?1 AND identity=?2 AND closed=0)`,
		region, id).Scan(&obs.last, &obs.busy)
	return obs, err
}

func startObservation(ctx context.Context, tx *sql.Tx, region Region, account, binding, trace string, before balanceObservation) error {
	if before.balance != nil && !validBalance(*before.balance) {
		return errors.New("kling: invalid initial balance")
	}
	id := observationIdentity(account, binding)
	// 同一写事务中标记其他在途任务。明确金额的任务也会改变余额。
	if _, err := tx.ExecContext(ctx, `UPDATE kling_credit_observations SET concurrent=1
		WHERE region=? AND identity=? AND closed=0 AND concurrent=0`, region, id); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `
		INSERT INTO kling_credit_observations(region,identity,trace_id,balance_before,concurrent)
		VALUES (?1,?2,?3,?4,?5 OR EXISTS(
			SELECT 1 FROM kling_credit_observations WHERE region=?1 AND identity=?2 AND seq>?6))`,
		region, id, trace, before.balance, before.busy, before.last)
	return err
}

func validBalance(value float64) bool {
	return value >= 0 && !math.IsInf(value, 0)
}

func (j *SubmitJournal) RecordBalanceAfter(ctx context.Context, region Region, account, trace string, after float64) (*domain.CreditAccounting, error) {
	if !validBalance(after) {
		return nil, errors.New("kling: invalid final balance")
	}
	return j.completeObservation(ctx, region, account, trace, &after, "")
}

func (j *SubmitJournal) completeObservation(ctx context.Context, region Region, account, trace string, after *float64, reason string) (*domain.CreditAccounting, error) {
	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	tx, err := j.db.BeginTx(writeCtx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	record, err := readRecord(tx.QueryRowContext(writeCtx, journalSelect+" WHERE j.trace_id=?", trace), region, account)
	if err != nil {
		return nil, err
	}
	if record.State != JournalSubmitted && reason != accountingReasonUncertain {
		return nil, ErrJournalConflict
	}
	if record.closed {
		return record.Accounting(), tx.Commit()
	}
	if record.reason == accountingReasonConflict {
		reason = record.reason
	}
	// 余额读取失败也关闭当前窗口，后续任务不能补写本次结果。
	if _, err := tx.ExecContext(writeCtx, `UPDATE kling_credit_observations
		SET balance_after=?, closed=1, reason=? WHERE trace_id=?`, after, reason, trace); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	record.closed, record.balanceAfter, record.reason = true, after, reason
	return record.Accounting(), nil
}
