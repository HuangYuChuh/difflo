package kling

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/google/uuid"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/staging"
)

// 仅在内存中保存准备结果，调用方无法替换素材地址或更改任务的账号。
type preparedTask struct {
	resource string
	before   balanceObservation
	binding  string
	account  string
	key      string
	tool     string
	model    string
	trace    uuid.UUID
	payload  map[string]any
}

func selectTool(spec domain.JobSpec, refs map[string]domain.MediaKind) (string, domain.JobSpec) {
	if tool, ok := spec.Extra["kling_tool"]; ok {
		spec.Extra = maps.Clone(spec.Extra)
		delete(spec.Extra, "kling_tool")
		return tool, spec
	}
	if spec.Kind == domain.MediaImage {
		if len(refs) > 0 {
			return "image_to_image", spec
		}
		return "text_to_image", spec
	}
	if spec.Kind == domain.MediaAudio {
		return "text_to_audio", spec
	}
	if spec.Extra["motionDirection"] != "" || spec.Extra["motionId"] != "" {
		return "motion_control", spec
	}
	for _, kind := range refs {
		if kind == domain.MediaVideo {
			return "omni_ref_video", spec
		}
	}
	if len(refs) > 0 {
		return "image_to_video", spec
	}
	return "text_to_video", spec
}

func (p *Provider) references(ctx context.Context, ids []string) (map[string]domain.MediaKind, error) {
	refs := make(map[string]domain.MediaKind, len(ids))
	for _, id := range ids {
		if p.assets == nil {
			return nil, errors.New("kling: reference store unavailable")
		}
		if _, ok := refs[id]; ok {
			continue
		}
		meta, err := p.assets.Stat(ctx, id)
		if err != nil {
			return nil, err
		}
		switch meta.MimeType {
		case staging.MimeJPEG, staging.MimePNG:
			refs[id] = domain.MediaImage
		case staging.MimeMP4:
			refs[id] = domain.MediaVideo
		default:
			return nil, staging.ErrUnsupportedFormat
		}
	}
	return refs, nil
}

func (p *Provider) Prepare(ctx context.Context, account string, spec domain.JobSpec) (adapter.PreparedPayload, error) {
	var empty adapter.PreparedPayload
	c, err := p.account(account)
	if err != nil {
		return empty, err
	}
	if !c.region.GenerationReady() {
		return empty, fmt.Errorf("%w: kling generation unavailable in this region", adapter.ErrCandidateIneligible)
	}
	if strings.TrimSpace(spec.IdempotencyKey) == "" {
		return empty, errors.New("kling: missing idempotency key")
	}
	if err := spec.ValidateAudio(); err != nil {
		return empty, fmt.Errorf("%w: %w", adapter.ErrCandidateIneligible, err)
	}
	refs, err := p.references(ctx, spec.ReferenceIDs)
	if err != nil {
		return empty, err
	}
	tool, spec := selectTool(spec, refs)
	if d := spec.Draft; d != nil {
		if account != d.AccountID || spec.Kind != domain.MediaVideo || len(spec.Extra) != 0 {
			return empty, ErrJournalAffinity
		}
		tool = finalTool
	} else if kind, ok := generationKinds[tool]; !ok || kind != spec.Kind {
		return empty, fmt.Errorf("%w: unknown kling_tool", adapter.ErrCandidateIneligible)
	}
	trace, err := uuid.NewV7()
	if err != nil {
		return empty, err
	}
	b, err := c.access(ctx, account)
	if err != nil {
		return empty, err
	}
	subjectBinding := c.store.BindingID(c.prefix, b.Subject)
	if c.binding == "" {
		refreshed, refErr := p.refreshBindingIfUnbound(account, c.region, subjectBinding)
		if refErr != nil {
			return empty, refErr
		}
		c.binding = refreshed
	}
	if c.binding == "" || c.binding != subjectBinding {
		return empty, fmt.Errorf("%w: reload newly linked account before generation", adapter.ErrCandidateIneligible)
	}
	var toolFilter []string
	if spec.Kind != domain.MediaAudio && spec.Draft == nil {
		toolFilter = []string{tool}
	}
	whoKey := whoAmICacheKey{
		account:    account,
		binding:    c.binding,
		region:     c.region,
		resource:   b.Resource,
		toolFilter: makeToolFilterKey(toolFilter),
	}
	id, cacheHit := p.cache.getWhoAmI(whoKey)
	if !cacheHit {
		discovery := map[string]any{"taskTraceId": trace.String()}
		if len(toolFilter) > 0 {
			discovery["tools"] = toolFilter
		}
		raw, err := b.remote.CallTool(ctx, account, b.AccessToken, "who_am_i", discovery)
		if err != nil {
			return empty, err
		}
		if err := json.Unmarshal(raw, &id); err != nil || id.User.ID <= 0 ||
			strconv.FormatInt(id.User.ID, 10) != b.Subject.Expose() || id.Models == nil {
			p.cache.invalidateAccount(account)
			return empty, errors.New("kling: invalid model catalog or changed account")
		}
		p.cache.setWhoAmI(whoKey, id)
	} else if id.User.ID <= 0 || strconv.FormatInt(id.User.ID, 10) != b.Subject.Expose() || id.Models == nil {
		p.cache.invalidateAccount(account)
		return empty, errors.New("kling: invalid model catalog or changed account")
	}
	toolsKey := capabilityCacheKey{
		account:  account,
		binding:  c.binding,
		region:   c.region,
		resource: b.Resource,
	}
	if spec.Kind == domain.MediaAudio || spec.Draft != nil || spec.Model == PreviewModel {
		if err := b.requireTool(ctx, account, tool, id.Models, p.cache, toolsKey); err != nil {
			if errors.Is(err, adapter.ErrCandidateIneligible) {
				p.cache.invalidateAccount(account)
			}
			return empty, err
		}
	}
	var plan ToolPlan
	if spec.Draft != nil {
		plan, err = p.draftPlan(ctx, c, b, spec, id.Models)
	} else {
		plan, err = id.Models.PlanTool(tool, spec, refs)
	}
	if err != nil {
		p.cache.invalidateAccount(account)
		return empty, fmt.Errorf("%w: %w", adapter.ErrCandidateIneligible, err)
	}
	before, err := p.journal.observe(ctx, c.region, account, c.binding)
	if err != nil {
		return empty, err
	}
	balance, err := c.balance(ctx, account, b)
	if err != nil {
		return empty, err
	}
	if balance <= 0 {
		return empty, fmt.Errorf("%w: kling balance exhausted", adapter.ErrCandidateIneligible)
	}
	before.balance = &balance
	urls := make(map[string]string, len(refs))
	for _, ref := range spec.ReferenceIDs {
		if _, ok := urls[ref]; ok {
			continue
		}
		asset, err := p.assets.Load(ctx, ref)
		if err != nil {
			return empty, err
		}
		urls[ref], err = c.upload(ctx, account, b, trace, asset)
		if err != nil {
			return empty, err
		}
	}
	payload, err := plan.Envelope(trace, urls)
	if err != nil {
		return empty, err
	}
	task := preparedTask{
		resource: b.Resource,
		before:   before,
		binding:  c.binding,
		account:  account, key: spec.IdempotencyKey, tool: plan.Tool,
		model: plan.Model, trace: trace, payload: payload,
	}
	return adapter.PreparedPayload{
		Provider: ProviderName, AccountID: account, Params: map[string]any{"task": task},
	}, nil
}

func (b authorization) requireTool(ctx context.Context, account, name string, catalog ModelCatalog, cache *capabilityCache, key capabilityCacheKey) error {
	tools, ok := cache.getToolsList(key)
	if !ok {
		var err error
		tools, err = b.remote.ListTools(ctx, account, b.AccessToken)
		if err != nil {
			return errors.New("kling: cannot verify current tool list")
		}
		cache.setToolsList(key, tools)
	}
	if !slices.Contains(catalog.generationTools(tools), name) {
		cache.invalidateAccount(account)
		return fmt.Errorf("%w: kling account does not have %s", adapter.ErrCandidateIneligible, name)
	}
	return nil
}
