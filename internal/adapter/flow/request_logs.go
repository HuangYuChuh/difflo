package flow

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/HuangYuChuh/difflo/internal/vault"
)

const (
	// RequestLogMaxEntries caps the persistent flow_request_logs table at the latest 1000 rows.
	RequestLogMaxEntries = 1000
	// DefaultRequestLogLimit is returned when a caller omits the list limit.
	DefaultRequestLogLimit = 200
)

type (
	requestLogSourceKey   struct{}
	suppressRequestLogKey struct{}
)

// WithRequestLogSource tags a context with the caller source recorded in flow_request_logs.
func WithRequestLogSource(ctx context.Context, source string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, requestLogSourceKey{}, strings.TrimSpace(source))
}

func requestLogSourceFromContext(ctx context.Context) string {
	if ctx == nil {
		return "adapter"
	}
	if v, ok := ctx.Value(requestLogSourceKey{}).(string); ok && strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v)
	}
	return "adapter"
}

// WithSuppressRequestLog suppresses automatic adapter-level request log recording when
// the caller records an end-to-end entry (for example, Test Page including staging persistence).
func WithSuppressRequestLog(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, suppressRequestLogKey{}, true)
}

func shouldSuppressRequestLog(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, ok := ctx.Value(suppressRequestLogKey{}).(bool)
	return ok && v
}

const flowRequestLogsSchema = `
CREATE TABLE IF NOT EXISTS flow_request_logs (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	model TEXT NOT NULL,
	account TEXT NOT NULL,
	status TEXT NOT NULL,
	duration_ms INTEGER NOT NULL,
	error TEXT NOT NULL DEFAULT '',
	kind TEXT NOT NULL DEFAULT '',
	source TEXT NOT NULL DEFAULT '',
	provider TEXT NOT NULL DEFAULT 'flow',
	region TEXT NOT NULL DEFAULT '',
	captcha_retries INTEGER NOT NULL DEFAULT 0,
	created_ms INTEGER NOT NULL
)`

const flowRequestLogsIndexSchema = `
CREATE INDEX IF NOT EXISTS idx_flow_request_logs_created_id
ON flow_request_logs (id DESC)`

// RequestLogEntry represents one persisted Flow generation request log record.
type RequestLogEntry struct {
	ID             int64     `json:"id"`
	Provider       string    `json:"provider"`
	Region         string    `json:"region,omitempty"`
	Model          string    `json:"model"`
	Account        string    `json:"account"`
	Status         string    `json:"status"`
	DurationMS     int64     `json:"duration_ms"`
	Error          string    `json:"error,omitempty"`
	Kind           string    `json:"kind,omitempty"`
	Source         string    `json:"source,omitempty"`
	CaptchaRetries int       `json:"captcha_retries"`
	CreatedAt      time.Time `json:"created_at"`
}

// RequestLogFilter narrows listed Flow request logs.
type RequestLogFilter struct {
	Provider string
	Account  string
	Model   string
	Status  string
	Limit   int
}

// RecordRequestLog inserts a redacted Flow request log entry and deletes the oldest
// entries in the same transaction so the table never exceeds RequestLogMaxEntries (1000).
func (j *Journal) RecordRequestLog(ctx context.Context, entry RequestLogEntry) (RequestLogEntry, error) {
	if j == nil || j.db == nil {
		return RequestLogEntry{}, errors.New("flow: request log db is not initialized")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), journalWriteTimeout)
	defer cancel()

	created := entry.CreatedAt.UTC()
	if created.IsZero() {
		created = time.Now().UTC()
	}
	durationMS := entry.DurationMS
	if durationMS < 0 {
		durationMS = 0
	}
	captchaRetries := entry.CaptchaRetries
	if captchaRetries < 0 {
		captchaRetries = 0
	}
	prov := strings.ToLower(strings.TrimSpace(entry.Provider))
	if prov == "" {
		prov = "flow"
	}
	clean := RequestLogEntry{
		Provider:       prov,
		Region:         strings.ToLower(strings.TrimSpace(entry.Region)),
		Model:          strings.TrimSpace(entry.Model),
		Account:        strings.TrimSpace(entry.Account),
		Status:         strings.TrimSpace(entry.Status),
		DurationMS:     durationMS,
		Error:          vault.Redact(strings.TrimSpace(entry.Error)),
		Kind:           strings.TrimSpace(entry.Kind),
		Source:         strings.TrimSpace(entry.Source),
		CaptchaRetries: captchaRetries,
		CreatedAt:      created,
	}
	if clean.Status == "" {
		clean.Status = "failed"
	}
	if clean.Source == "" {
		clean.Source = "adapter"
	}

	tx, err := j.db.BeginTx(writeCtx, nil)
	if err != nil {
		return RequestLogEntry{}, err
	}
	defer func() { _ = tx.Rollback() }()

	res, err := tx.ExecContext(writeCtx, `
		INSERT INTO flow_request_logs (provider, region, model, account, status, duration_ms, error, kind, source, captcha_retries, created_ms)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		clean.Provider,
		clean.Region,
		clean.Model,
		clean.Account,
		clean.Status,
		clean.DurationMS,
		clean.Error,
		clean.Kind,
		clean.Source,
		clean.CaptchaRetries,
		clean.CreatedAt.UnixMilli(),
	)
	if err != nil {
		return RequestLogEntry{}, err
	}
	id, err := res.LastInsertId()
	if err != nil {
		return RequestLogEntry{}, err
	}
	clean.ID = id

	if _, err := tx.ExecContext(writeCtx, `
		DELETE FROM flow_request_logs
		WHERE id NOT IN (
			SELECT id FROM flow_request_logs
			ORDER BY id DESC
			LIMIT ?
		)`, RequestLogMaxEntries); err != nil {
		return RequestLogEntry{}, err
	}

	if err := tx.Commit(); err != nil {
		return RequestLogEntry{}, err
	}
	return clean, nil
}

// ListRequestLogs returns persisted Flow request logs ordered newest-first.
func (j *Journal) ListRequestLogs(ctx context.Context, filter RequestLogFilter) ([]RequestLogEntry, int, error) {
	if j == nil || j.db == nil {
		return nil, 0, errors.New("flow: request log db is not initialized")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	limit := filter.Limit
	if limit <= 0 {
		limit = DefaultRequestLogLimit
	}
	if limit > RequestLogMaxEntries {
		limit = RequestLogMaxEntries
	}

	var (
		clauses []string
		args    []any
	)
	if prov := strings.ToLower(strings.TrimSpace(filter.Provider)); prov != "" && prov != "all" {
		clauses = append(clauses, "LOWER(provider) = LOWER(?)")
		args = append(args, prov)
	}
	if acc := strings.TrimSpace(filter.Account); acc != "" {
		clauses = append(clauses, "account = ?")
		args = append(args, acc)
	}
	if model := strings.TrimSpace(filter.Model); model != "" {
		clauses = append(clauses, "model = ?")
		args = append(args, model)
	}
	if status := strings.TrimSpace(filter.Status); status != "" {
		clauses = append(clauses, "LOWER(status) = LOWER(?)")
		args = append(args, status)
	}

	where := ""
	if len(clauses) > 0 {
		where = " WHERE " + strings.Join(clauses, " AND ")
	}

	var total int
	countQuery := `SELECT COUNT(*) FROM flow_request_logs` + where
	if err := j.db.QueryRowContext(ctx, countQuery, args...).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("flow: count request logs: %w", err)
	}

	selectQuery := `SELECT id, provider, region, model, account, status, duration_ms, error, kind, source, captcha_retries, created_ms FROM flow_request_logs` +
		where + ` ORDER BY id DESC LIMIT ?`
	queryArgs := append(append([]any(nil), args...), limit)
	rows, err := j.db.QueryContext(ctx, selectQuery, queryArgs...)
	if err != nil {
		return nil, 0, fmt.Errorf("flow: list request logs: %w", err)
	}
	defer func() { _ = rows.Close() }()

	out := make([]RequestLogEntry, 0, min(limit, total))
	for rows.Next() {
		var (
			rec       RequestLogEntry
			createdMS int64
		)
		if err := rows.Scan(
			&rec.ID,
			&rec.Provider,
			&rec.Region,
			&rec.Model,
			&rec.Account,
			&rec.Status,
			&rec.DurationMS,
			&rec.Error,
			&rec.Kind,
			&rec.Source,
			&rec.CaptchaRetries,
			&createdMS,
		); err != nil {
			return nil, 0, fmt.Errorf("flow: scan request log: %w", err)
		}
		if strings.TrimSpace(rec.Provider) == "" {
			rec.Provider = "flow"
		}
		if rec.CaptchaRetries < 0 {
			rec.CaptchaRetries = 0
		}
		rec.Error = vault.Redact(rec.Error)
		rec.CreatedAt = time.UnixMilli(createdMS).UTC()
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, 0, fmt.Errorf("flow: iterate request logs: %w", err)
	}
	return out, total, nil
}

func (a *Adapter) recordRequestLog(
	ctx context.Context,
	accountID string,
	model string,
	kind string,
	startedAt time.Time,
	status string,
	err error,
	extraSecrets ...string,
) {
	if a == nil || a.journal == nil || shouldSuppressRequestLog(ctx) {
		return
	}
	errMsg := ""
	if err != nil {
		errMsg = redactSecrets(err.Error(), extraSecrets...)
	}
	_, _ = a.journal.RecordRequestLog(ctx, RequestLogEntry{
		Model:          model,
		Account:        accountID,
		Status:         status,
		DurationMS:     max(0, time.Since(startedAt).Milliseconds()),
		Error:          errMsg,
		Kind:           kind,
		Source:         requestLogSourceFromContext(ctx),
		CaptchaRetries: CaptchaRetriesFromContext(ctx),
		CreatedAt:      a.clock().UTC(),
	})
}
