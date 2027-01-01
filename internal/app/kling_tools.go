package app

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/adapter/flow"
	"github.com/HuangYuChuh/difflo/internal/adapter/kling"
	"github.com/HuangYuChuh/difflo/internal/gateway"
	"github.com/HuangYuChuh/difflo/internal/ledger"
	"github.com/HuangYuChuh/difflo/internal/staging"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

// KlingToolsService bridges Kling's official Remote MCP extended creation tools
// across both HTTP REST (/v1/providers/kling/...) and Difflo's MCP server.
type KlingToolsService = gateway.KlingToolsService

type klingToolsService struct {
	provider *kling.Provider
	catalog  *klingCatalogService
	ledger   ledger.Ledger
	logs     *flowRequestLogStore
}

var _ KlingToolsService = (*klingToolsService)(nil)

// NewKlingToolsService constructs a KlingToolsService backed by provider, optional dynamic account catalog,
// optional ledger account snapshot fallback, and optional unified SQLite request logs.
func NewKlingToolsService(
	provider *kling.Provider,
	catalog *klingCatalogService,
	activeLedger ledger.Ledger,
	logs *flowRequestLogStore,
) KlingToolsService {
	return newKlingToolsService(provider, catalog, activeLedger, logs)
}

func newKlingToolsService(
	provider *kling.Provider,
	catalog *klingCatalogService,
	activeLedger ledger.Ledger,
	logs *flowRequestLogStore,
) *klingToolsService {
	return &klingToolsService{
		provider: provider,
		catalog:  catalog,
		ledger:   activeLedger,
		logs:     logs,
	}
}

type resolvedKlingAccount struct {
	provider *kling.Provider
	id       string
	region   string
}

type candidateKlingAccount struct {
	id      string
	region  string
	enabled bool
}

func (s *klingToolsService) resolveAccount(ctx context.Context, requestedID string) (resolvedKlingAccount, error) {
	if s == nil {
		return resolvedKlingAccount{}, gateway.ErrServiceUnavailable
	}
	cleanID := strings.TrimSpace(requestedID)
	if cleanID != "" && (strings.ContainsAny(cleanID, "/\\") || strings.IndexFunc(cleanID, unicode.IsControl) >= 0) {
		return resolvedKlingAccount{}, fmt.Errorf("%w: invalid account_id", gateway.ErrInvalidRequest)
	}

	var (
		provider   = s.provider
		candidates []candidateKlingAccount
	)

	if s.catalog != nil {
		s.catalog.mu.Lock()
		if s.catalog.provider != nil {
			provider = s.catalog.provider
		}
		ledgerMap := s.catalog.ledgerMapLocked(ctx)
		candidates = make([]candidateKlingAccount, 0, len(s.catalog.order))
		for _, id := range s.catalog.order {
			rec := s.catalog.records[id]
			enabled := rec.Enabled
			if enabled && len(ledgerMap) > 0 {
				if ledgerAcc, inLedger := ledgerMap[id]; inLedger && !ledgerAcc.Enabled {
					enabled = false
				}
			}
			candidates = append(candidates, candidateKlingAccount{
				id:      rec.ID,
				region:  rec.Region,
				enabled: enabled,
			})
		}
		s.catalog.mu.Unlock()
	} else if provider != nil {
		if s.ledger != nil {
			if snap, err := s.ledger.Snapshot(ctx); err == nil {
				for _, acc := range snap {
					if !strings.EqualFold(strings.TrimSpace(acc.Provider), kling.ProviderName) {
						continue
					}
					reg, _ := provider.AccountRegion(acc.ID)
					candidates = append(candidates, candidateKlingAccount{
						id:      acc.ID,
						region:  string(reg),
						enabled: acc.Enabled,
					})
				}
			}
		}
		if len(candidates) == 0 {
			for _, id := range provider.AccountIDs() {
				reg, _ := provider.AccountRegion(id)
				candidates = append(candidates, candidateKlingAccount{
					id:      id,
					region:  string(reg),
					enabled: true,
				})
			}
		}
	}

	if provider == nil {
		return resolvedKlingAccount{}, fmt.Errorf("%w: kling provider is not enabled", gateway.ErrServiceUnavailable)
	}

	if cleanID != "" {
		for _, c := range candidates {
			if c.id == cleanID {
				if !c.enabled {
					return resolvedKlingAccount{}, fmt.Errorf("%w: kling account %q is disabled", gateway.ErrInvalidRequest, cleanID)
				}
				return resolvedKlingAccount{provider: provider, id: c.id, region: c.region}, nil
			}
		}
		return resolvedKlingAccount{}, fmt.Errorf("%w: %w: %q", gateway.ErrKlingNotFound, gateway.ErrKlingAccountNotFound, cleanID)
	}

	var enabled []candidateKlingAccount
	for _, c := range candidates {
		if c.enabled {
			enabled = append(enabled, c)
		}
	}
	switch len(enabled) {
	case 0:
		return resolvedKlingAccount{}, fmt.Errorf("%w: no enabled kling account available", gateway.ErrServiceUnavailable)
	case 1:
		return resolvedKlingAccount{provider: provider, id: enabled[0].id, region: enabled[0].region}, nil
	default:
		return resolvedKlingAccount{}, fmt.Errorf("%w: multiple enabled kling accounts exist (%d); specify account_id", gateway.ErrInvalidRequest, len(enabled))
	}
}

func (s *klingToolsService) ListTools(ctx context.Context, accountID string) (gateway.KlingToolsListOutput, error) {
	startedAt := time.Now()
	acc, err := s.resolveAccount(ctx, accountID)
	if err != nil {
		s.recordLog(ctx, "", "tools/list", strings.TrimSpace(accountID), "tool", startedAt, err)
		return gateway.KlingToolsListOutput{}, err
	}
	tools, callErr := acc.provider.ListAccountTools(ctx, acc.id)
	if callErr != nil {
		mapped := mapKlingToolError(callErr, false)
		s.recordLog(ctx, acc.region, "tools/list", acc.id, "tool", startedAt, mapped)
		return gateway.KlingToolsListOutput{}, mapped
	}
	views := make([]gateway.KlingAccountToolView, len(tools))
	for i, t := range tools {
		views[i] = gateway.KlingAccountToolView{
			Name:        t.Name,
			Description: t.Description,
			InputSchema: t.InputSchema,
		}
	}
	s.recordLog(ctx, acc.region, "tools/list", acc.id, "tool", startedAt, nil)
	return gateway.KlingToolsListOutput{
		Provider:  kling.ProviderName,
		AccountID: acc.id,
		Region:    acc.region,
		Tools:     views,
	}, nil
}

func (s *klingToolsService) ListElements(ctx context.Context, accountID, taskTraceID string) (gateway.KlingToolCallOutput, error) {
	return s.execRawTool(ctx, accountID, kling.ToolElementList, "tool", func(acc resolvedKlingAccount) ([]byte, error) {
		return acc.provider.ListElements(ctx, acc.id, taskTraceID)
	})
}

func (s *klingToolsService) GetElement(ctx context.Context, accountID, elementID, taskTraceID string) (gateway.KlingToolCallOutput, error) {
	return s.execRawTool(ctx, accountID, kling.ToolElementGet, "tool", func(acc resolvedKlingAccount) ([]byte, error) {
		return acc.provider.GetElement(ctx, acc.id, elementID, taskTraceID)
	})
}

func (s *klingToolsService) CreateElement(ctx context.Context, in gateway.KlingElementCreateInput) (gateway.KlingToolCallOutput, error) {
	return s.execRawTool(ctx, in.AccountID, kling.ToolElementCreate, "tool", func(acc resolvedKlingAccount) ([]byte, error) {
		return acc.provider.CreateElement(ctx, acc.id, kling.ElementUpsertParams{
			Name:             in.Name,
			Description:      in.Description,
			Resource:         toKlingElementResource(in.Resource),
			Tags:             in.Tags,
			ReferenceIDs:     in.ReferenceIDs,
			VoiceReferenceID: in.VoiceReferenceID,
			TaskTraceID:      in.TaskTraceID,
		})
	})
}

func (s *klingToolsService) UpdateElement(ctx context.Context, in gateway.KlingElementUpdateInput) (gateway.KlingToolCallOutput, error) {
	return s.execRawTool(ctx, in.AccountID, kling.ToolElementUpdate, "tool", func(acc resolvedKlingAccount) ([]byte, error) {
		return acc.provider.UpdateElement(ctx, acc.id, kling.ElementUpsertParams{
			ID:               in.ElementID,
			Name:             in.Name,
			Description:      in.Description,
			Resource:         toKlingElementResource(in.Resource),
			Tags:             in.Tags,
			ReferenceIDs:     in.ReferenceIDs,
			VoiceReferenceID: in.VoiceReferenceID,
			TaskTraceID:      in.TaskTraceID,
		})
	})
}

func (s *klingToolsService) DeleteElement(ctx context.Context, accountID, elementID, taskTraceID string) (gateway.KlingToolCallOutput, error) {
	return s.execRawTool(ctx, accountID, kling.ToolElementDelete, "tool", func(acc resolvedKlingAccount) ([]byte, error) {
		return acc.provider.DeleteElement(ctx, acc.id, elementID, taskTraceID)
	})
}

func (s *klingToolsService) ListMotions(ctx context.Context, accountID, taskTraceID string) (gateway.KlingToolCallOutput, error) {
	return s.execRawTool(ctx, accountID, kling.ToolMotionLibraryList, "tool", func(acc resolvedKlingAccount) ([]byte, error) {
		return acc.provider.ListMotions(ctx, acc.id, taskTraceID)
	})
}

func (s *klingToolsService) ListVoices(ctx context.Context, accountID, taskTraceID string) (gateway.KlingToolCallOutput, error) {
	return s.execRawTool(ctx, accountID, kling.ToolVoiceList, "audio", func(acc resolvedKlingAccount) ([]byte, error) {
		return acc.provider.ListVoices(ctx, acc.id, taskTraceID)
	})
}

func (s *klingToolsService) CreateVoice(ctx context.Context, in gateway.KlingVoiceCreateInput) (gateway.KlingToolCallOutput, error) {
	return s.execRawTool(ctx, in.AccountID, kling.ToolVoiceCreate, "audio", func(acc resolvedKlingAccount) ([]byte, error) {
		return acc.provider.CreateVoice(ctx, acc.id, kling.VoiceCreateParams{
			Name:         in.Name,
			Description:  in.Description,
			URL:          in.URL,
			ReferenceID:  in.ReferenceID,
			ReferenceIDs: in.ReferenceIDs,
			Tags:         in.Tags,
			Arguments:    in.Arguments,
			TaskTraceID:  in.TaskTraceID,
		})
	})
}

func (s *klingToolsService) SubmitAudioEdit(ctx context.Context, in gateway.KlingAudioEditInput) (gateway.KlingAudioEditOutput, error) {
	startedAt := time.Now()
	logModel := strings.TrimSpace(in.Model)
	if logModel == "" {
		logModel = kling.ToolAudioEdit
	}
	acc, err := s.resolveAccount(ctx, in.AccountID)
	if err != nil {
		s.recordLog(ctx, "", logModel, strings.TrimSpace(in.AccountID), "audio", startedAt, err)
		return gateway.KlingAudioEditOutput{}, err
	}

	inputs := make([]kling.AudioEditInput, len(in.Inputs))
	for i, item := range in.Inputs {
		inputs[i] = kling.AudioEditInput{
			Name:        item.Name,
			InputType:   item.InputType,
			URL:         item.URL,
			VoiceID:     item.VoiceID,
			ReferenceID: item.ReferenceID,
		}
	}
	hasIdempotencyKey := strings.TrimSpace(in.IdempotencyKey) != ""
	res, callErr := acc.provider.SubmitAudioEdit(ctx, acc.id, kling.AudioEditParams{
		IdempotencyKey: in.IdempotencyKey,
		Model:          in.Model,
		Prompt:         in.Prompt,
		Arguments:      in.Arguments,
		Inputs:         inputs,
		ReferenceIDs:   in.ReferenceIDs,
		Rationale:      in.Rationale,
		WorkflowSource: in.WorkflowSource,
		TaskTraceID:    in.TaskTraceID,
	})
	if callErr != nil {
		mapped := mapKlingToolError(callErr, hasIdempotencyKey)
		s.recordLog(ctx, acc.region, logModel, acc.id, "audio", startedAt, mapped)
		return gateway.KlingAudioEditOutput{}, mapped
	}
	s.recordLog(ctx, acc.region, logModel, acc.id, "audio", startedAt, nil)
	return gateway.KlingAudioEditOutput{
		Provider:        res.Provider,
		AccountID:       res.AccountID,
		Region:          res.Region,
		GenerationID:    res.GenerationID,
		UpstreamJobID:   res.UpstreamJobID,
		TaskTraceID:     res.TaskTraceID,
		SubmittedAt:     res.SubmittedAt,
		CreditsConsumed: res.CreditsConsumed,
		Result:          res.Raw,
	}, nil
}

func (s *klingToolsService) execRawTool(
	ctx context.Context,
	accountID string,
	toolName string,
	kind string,
	fn func(resolvedKlingAccount) ([]byte, error),
) (gateway.KlingToolCallOutput, error) {
	startedAt := time.Now()
	acc, err := s.resolveAccount(ctx, accountID)
	if err != nil {
		s.recordLog(ctx, "", toolName, strings.TrimSpace(accountID), kind, startedAt, err)
		return gateway.KlingToolCallOutput{}, err
	}
	raw, callErr := fn(acc)
	if callErr != nil {
		mapped := mapKlingToolError(callErr, false)
		s.recordLog(ctx, acc.region, toolName, acc.id, kind, startedAt, mapped)
		return gateway.KlingToolCallOutput{}, mapped
	}
	s.recordLog(ctx, acc.region, toolName, acc.id, kind, startedAt, nil)
	return gateway.KlingToolCallOutput{
		Provider:  kling.ProviderName,
		AccountID: acc.id,
		Region:    acc.region,
		Tool:      toolName,
		Result:    raw,
	}, nil
}

func toKlingElementResource(in *gateway.KlingElementResource) *kling.ElementResource {
	if in == nil {
		return nil
	}
	out := &kling.ElementResource{
		Cover: in.Cover,
		Video: in.Video,
		Voice: in.Voice,
	}
	if len(in.Secondary) > 0 {
		out.Secondary = make([]kling.ElementSecondaryInput, len(in.Secondary))
		for i, item := range in.Secondary {
			out.Secondary[i] = kling.ElementSecondaryInput{
				Name:      item.Name,
				InputType: item.InputType,
				URL:       item.URL,
				VoiceID:   item.VoiceID,
			}
		}
	}
	return out
}

func mapKlingToolError(err error, hasIdempotencyKey bool) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) {
		return context.Canceled
	}
	clean := gateway.SanitizeMessage(vault.Redact(err.Error()))
	switch {
	case errors.Is(err, kling.ErrToolUnavailable):
		return fmt.Errorf("%w: %s", gateway.ErrKlingToolUnavailable, clean)
	case errors.Is(err, kling.ErrAuthorizationRequired), errors.Is(err, adapter.ErrOriginalLoginRequired):
		return fmt.Errorf("%w: %s", gateway.ErrKlingAuthorizationRequired, clean)
	case errors.Is(err, kling.ErrResourceNotFound), errors.Is(err, staging.ErrAssetNotFound):
		return fmt.Errorf("%w: %s", gateway.ErrKlingNotFound, clean)
	case errors.Is(err, adapter.ErrInvalidSpec),
		errors.Is(err, staging.ErrInvalidAssetID),
		errors.Is(err, staging.ErrUnsupportedFormat),
		errors.Is(err, staging.ErrAssetTooLarge),
		errors.Is(err, staging.ErrEmptyAsset):
		return fmt.Errorf("%w: %s", gateway.ErrInvalidRequest, clean)
	case errors.Is(err, kling.ErrSubmitUncertain), errors.Is(err, adapter.ErrSubmitUncertain):
		return fmt.Errorf("%w: %s", gateway.ErrKlingSubmitUncertain, clean)
	case errors.Is(err, kling.ErrJournalAffinity), errors.Is(err, adapter.ErrReceiptIdentity):
		if hasIdempotencyKey {
			return fmt.Errorf("%w: idempotency_key belongs to another account: %s", gateway.ErrInvalidRequest, clean)
		}
		return fmt.Errorf("%w: %s", gateway.ErrKlingAuthorizationRequired, clean)
	case errors.Is(err, adapter.ErrSubmitRejectedBeforeCommit):
		lower := strings.ToLower(clean)
		if strings.Contains(lower, "unauthorized") || strings.Contains(lower, "entitlement") ||
			strings.Contains(lower, "http 401") || strings.Contains(lower, "http 403") {
			return fmt.Errorf("%w: %s", gateway.ErrKlingAuthorizationRequired, clean)
		}
		return fmt.Errorf("%w: %s", gateway.ErrKlingUpstreamError, clean)
	case errors.Is(err, adapter.ErrCandidateIneligible):
		if strings.Contains(strings.ToLower(clean), "account not configured") {
			return fmt.Errorf("%w: %s", gateway.ErrKlingNotFound, clean)
		}
		return fmt.Errorf("%w: %s", gateway.ErrKlingUpstreamError, clean)
	default:
		return fmt.Errorf("%w: %s", gateway.ErrKlingUpstreamError, clean)
	}
}

func (s *klingToolsService) recordLog(
	ctx context.Context,
	region string,
	modelOrTool string,
	accountID string,
	kind string,
	startedAt time.Time,
	callErr error,
) {
	if s == nil || s.logs == nil {
		return
	}
	status := "succeeded"
	errMsg := ""
	if callErr != nil {
		status = "failed"
		if errors.Is(callErr, gateway.ErrKlingSubmitUncertain) {
			status = "uncertain"
		}
		errMsg = gateway.SanitizeMessage(vault.Redact(callErr.Error()))
	}
	source := gateway.RequestSourceFromContext(ctx)
	_, _ = s.logs.Record(ctx, flow.RequestLogEntry{
		Provider:   kling.ProviderName,
		Region:     region,
		Model:      modelOrTool,
		Account:    accountID,
		Status:     status,
		DurationMS: max(0, time.Since(startedAt).Milliseconds()),
		Error:      errMsg,
		Kind:       kind,
		Source:     source,
	})
}
