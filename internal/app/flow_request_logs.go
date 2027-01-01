package app

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter/flow"
	"github.com/HuangYuChuh/difflo/internal/gateway"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

type flowRequestLogStore struct {
	mu      sync.Mutex
	dbPath  string
	journal *flow.Journal
	closed  bool
}

func newFlowRequestLogStore(ctx context.Context, dbPath string) (*flowRequestLogStore, error) {
	path := strings.TrimSpace(dbPath)
	if path == "" {
		path = ":memory:"
	}
	j, err := flow.OpenJournal(ctx, path)
	if err != nil {
		return nil, err
	}
	return &flowRequestLogStore{
		dbPath:  path,
		journal: j,
	}, nil
}

func (s *flowRequestLogStore) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.journal == nil {
		return nil
	}
	s.closed = true
	return s.journal.Close()
}

func (s *flowRequestLogStore) Record(ctx context.Context, entry flow.RequestLogEntry, extraSecrets ...string) (flow.RequestLogEntry, error) {
	if s == nil || s.journal == nil {
		return flow.RequestLogEntry{}, nil
	}
	clean := entry
	if clean.Error != "" {
		clean.Error = scrubAppSecrets(clean.Error, extraSecrets...)
		clean.Error = vault.Redact(clean.Error)
	}
	if clean.CreatedAt.IsZero() {
		clean.CreatedAt = time.Now().UTC()
	}
	return s.journal.RecordRequestLog(ctx, clean)
}

func (s *flowRequestLogStore) listWithProvider(ctx context.Context, provider string, filter gateway.FlowRequestLogFilter) ([]gateway.FlowRequestLogView, int, error) {
	if s == nil || s.journal == nil {
		return []gateway.FlowRequestLogView{}, 0, nil
	}
	entries, total, err := s.journal.ListRequestLogs(ctx, flow.RequestLogFilter{
		Provider: provider,
		Account:  filter.Account,
		Model:    filter.Model,
		Status:   filter.Status,
		Limit:    filter.Limit,
	})
	if err != nil {
		return nil, 0, err
	}
	out := make([]gateway.FlowRequestLogView, len(entries))
	for i, e := range entries {
		prov := strings.ToLower(strings.TrimSpace(e.Provider))
		if prov == "" {
			prov = "flow"
		}
		out[i] = gateway.FlowRequestLogView{
			ID:             e.ID,
			Provider:       prov,
			Region:         e.Region,
			Model:          e.Model,
			Account:        e.Account,
			Status:         e.Status,
			DurationMS:     e.DurationMS,
			Error:          gateway.SanitizeMessage(vault.Redact(e.Error)),
			Kind:           e.Kind,
			Source:         e.Source,
			CaptchaRetries: max(0, e.CaptchaRetries),
			CreatedAt:      e.CreatedAt,
		}
	}
	return out, total, nil
}

func (s *flowRequestLogStore) ListRequestLogs(ctx context.Context, filter gateway.FlowRequestLogFilter) ([]gateway.FlowRequestLogView, int, error) {
	return s.listWithProvider(ctx, "flow", filter)
}

func (s *flowRequestLogStore) ListUnifiedRequestLogs(ctx context.Context, filter gateway.FlowRequestLogFilter) ([]gateway.FlowRequestLogView, int, error) {
	return s.listWithProvider(ctx, filter.Provider, filter)
}

var (
	_ gateway.FlowRequestLogService    = (*flowRequestLogStore)(nil)
	_ gateway.UnifiedRequestLogService = (*flowRequestLogStore)(nil)
)
