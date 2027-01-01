package kling

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/google/uuid"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/mcpclient"
	"github.com/HuangYuChuh/difflo/internal/staging"
)

type VoiceCreateParams struct {
	Name         string         `json:"name,omitempty"`
	Description  string         `json:"description,omitempty"`
	URL          string         `json:"url,omitempty"`
	ReferenceID  string         `json:"reference_id,omitempty"`
	ReferenceIDs []string       `json:"reference_ids,omitempty"`
	Tags         []string       `json:"tags,omitempty"`
	Arguments    map[string]any `json:"arguments,omitempty"`
	TaskTraceID  string         `json:"taskTraceId,omitempty"`
}

type AudioEditInput struct {
	Name        string `json:"name"`
	InputType   string `json:"inputType,omitempty"`
	URL         string `json:"url,omitempty"`
	VoiceID     string `json:"voiceId,omitempty"`
	ReferenceID string `json:"reference_id,omitempty"`
}

type AudioEditParams struct {
	IdempotencyKey string           `json:"idempotency_key,omitempty"`
	Model          string           `json:"model,omitempty"`
	Prompt         string           `json:"prompt,omitempty"`
	Arguments      map[string]any   `json:"arguments,omitempty"`
	Inputs         []AudioEditInput `json:"inputs,omitempty"`
	ReferenceIDs   []string         `json:"reference_ids,omitempty"`
	Rationale      string           `json:"rationale,omitempty"`
	WorkflowSource string           `json:"workflowSource,omitempty"`
	TaskTraceID    string           `json:"taskTraceId,omitempty"`
}

type AudioEditResult struct {
	Provider        string          `json:"provider"`
	AccountID       string          `json:"account_id"`
	Region          string          `json:"region"`
	GenerationID    string          `json:"generation_id"`
	UpstreamJobID   string          `json:"upstream_job_id"`
	TaskTraceID     string          `json:"task_trace_id"`
	SubmittedAt     time.Time       `json:"submitted_at"`
	CreditsConsumed *float64        `json:"credits_consumed,omitempty"`
	Raw             json.RawMessage `json:"raw,omitempty"`
}

// ListVoices invokes Kling's account-gated voice_list tool after live/cached tools/list verification.
func (p *Provider) ListVoices(ctx context.Context, account string, taskTraceID ...string) (json.RawMessage, error) {
	return p.callSimpleExtendedTool(ctx, account, ToolVoiceList, nil, taskTraceID...)
}

// CreateVoice invokes Kling's account-gated voice_create tool with staged audio reference upload or SSRF-safe HTTPS URL validation.
func (p *Provider) CreateVoice(ctx context.Context, account string, params VoiceCreateParams) (json.RawMessage, error) {
	trace, err := resolveTaskTraceID(params.TaskTraceID)
	if err != nil {
		return nil, err
	}
	cleanedTags, err := sanitizeTagList(params.Tags)
	if err != nil {
		return nil, err
	}
	refID, err := normalizeSingleAudioReferenceID(params.ReferenceID, params.ReferenceIDs)
	if err != nil {
		return nil, err
	}
	rawURL := strings.TrimSpace(params.URL)
	if refID != "" && rawURL != "" {
		return nil, fmt.Errorf("%w: voice_create accepts either reference_id or url, not both", adapter.ErrInvalidSpec)
	}

	sess, err := p.openExtendedSession(ctx, account, GenerationScopes)
	if err != nil {
		return nil, err
	}
	region := sess.client.region
	extras := sess.client.extraMediaDomains
	if rawURL != "" && !region.validReferenceURL(rawURL, extras) {
		return nil, fmt.Errorf("%w: untrusted or invalid voice audio URL", adapter.ErrInvalidSpec)
	}
	if err := validateArgumentURLs(region, extras, params.Arguments); err != nil {
		return nil, err
	}

	toolInfo, err := p.requireExtendedTool(ctx, account, sess, ToolVoiceCreate)
	if err != nil {
		return nil, err
	}

	var resolvedAudioURL = rawURL
	if refID != "" {
		if p.assets == nil {
			return nil, errors.New("kling: reference store unavailable")
		}
		asset, err := p.assets.Load(ctx, refID)
		if err != nil {
			return nil, err
		}
		if asset.Meta.MimeType != staging.MimeMP3 && asset.Meta.MimeType != staging.MimeWAV {
			return nil, fmt.Errorf("%w: voice_create reference_id must be an MP3 or WAV audio asset", adapter.ErrInvalidSpec)
		}
		resolvedAudioURL, err = sess.client.uploadExtended(ctx, account, sess.auth, trace, asset)
		if err != nil {
			return nil, err
		}
	}

	payload, err := buildVoiceCreatePayload(toolInfo, trace, params, cleanedTags, resolvedAudioURL)
	if err != nil {
		return nil, err
	}

	raw, err := sess.auth.remote.CallTool(ctx, account, sess.auth.AccessToken, ToolVoiceCreate, payload)
	if err != nil {
		return nil, p.classifyExtendedCallError(account, err)
	}
	return sanitizeJSONRaw(raw), nil
}

// SubmitAudioEdit invokes Kling's account-gated audio_edit tool with generation.create scope enforcement,
// live tools/list gating, UUIDv7 taskTraceId, SubmitJournal anti-double-deduction, and Stage 4A error classification.
func (p *Provider) SubmitAudioEdit(ctx context.Context, account string, params AudioEditParams) (AudioEditResult, error) {
	var empty AudioEditResult
	trace, err := resolveTaskTraceID(params.TaskTraceID)
	if err != nil {
		return empty, err
	}

	sess, err := p.openExtendedSession(ctx, account, GenerationScopes)
	if err != nil {
		return empty, err
	}
	region := sess.client.region
	extras := sess.client.extraMediaDomains
	if err := validateArgumentURLs(region, extras, params.Arguments); err != nil {
		return empty, err
	}

	idemKey := strings.TrimSpace(params.IdempotencyKey)
	if idemKey != "" {
		rec, lookupErr := p.journal.Lookup(ctx, region, account, idemKey)
		if errors.Is(lookupErr, ErrJournalAffinity) {
			return empty, ErrJournalAffinity
		}
		if lookupErr != nil && !errors.Is(lookupErr, sql.ErrNoRows) {
			return empty, lookupErr
		}
		if lookupErr == nil {
			if rec.ToolName != ToolAudioEdit {
				return empty, fmt.Errorf("%w: idempotency_key already belongs to %s", adapter.ErrInvalidSpec, rec.ToolName)
			}
			if rec.BindingID != "" && rec.BindingID != sess.binding {
				return empty, ErrJournalAffinity
			}
			if rec.State == JournalSubmitted && rec.GenerationID != "" {
				var costCopy *float64
				if rec.Credits != nil {
					v := *rec.Credits
					costCopy = &v
				}
				return AudioEditResult{
					Provider:        ProviderName,
					AccountID:       account,
					Region:          string(region),
					GenerationID:    rec.GenerationID,
					UpstreamJobID:   string(region) + ":" + rec.GenerationID,
					TaskTraceID:     rec.TaskTraceID.String(),
					SubmittedAt:     rec.UpdatedAt,
					CreditsConsumed: costCopy,
				}, nil
			}
			return empty, ErrSubmitUncertain
		}
	} else {
		idemKey = ToolAudioEdit + ":" + trace.String()
	}

	toolInfo, err := p.requireExtendedTool(ctx, account, sess, ToolAudioEdit)
	if err != nil {
		return empty, err
	}

	resolvedInputs, uploadedRefs, err := p.prepareAudioEditMedia(ctx, account, sess, trace, params.Inputs, params.ReferenceIDs)
	if err != nil {
		return empty, err
	}

	payload, journalModel, err := buildAudioEditPayload(toolInfo, trace, params, resolvedInputs, uploadedRefs)
	if err != nil {
		return empty, err
	}

	sub, err := p.journal.claimWithBalance(ctx, region, account, idemKey, ToolAudioEdit, journalModel, trace, sess.binding, balanceObservation{})
	if err != nil {
		if errors.Is(err, ErrAlreadyRecorded) {
			return empty, ErrSubmitUncertain
		}
		return empty, err
	}
	sub.onInvalidate = func() { p.cache.invalidateAccount(account) }

	raw, text, callErr := sess.auth.remote.CallSubmission(ctx, account, sess.auth.AccessToken, ToolAudioEdit, payload)
	receipt, finishErr := sub.finishWithText(ctx, raw, text, callErr)
	if finishErr != nil {
		return empty, finishErr
	}

	_, genID, _ := strings.Cut(receipt.UpstreamJobID, ":")
	var costPtr *float64
	if receipt.CreditCostKnown {
		v := receipt.CreditCost
		costPtr = &v
	}
	rawOut := sanitizeJSONRaw(raw)
	if len(rawOut) == 0 && len(bytes.TrimSpace(text)) > 0 && json.Valid(bytes.TrimSpace(text)) {
		rawOut = sanitizeJSONRaw(bytes.TrimSpace(text))
	}
	return AudioEditResult{
		Provider:        ProviderName,
		AccountID:       account,
		Region:          string(region),
		GenerationID:    genID,
		UpstreamJobID:   receipt.UpstreamJobID,
		TaskTraceID:     receipt.TaskTraceID,
		SubmittedAt:     receipt.SubmittedAt,
		CreditsConsumed: costPtr,
		Raw:             rawOut,
	}, nil
}

func normalizeSingleAudioReferenceID(primary string, list []string) (string, error) {
	var ids []string
	if clean := strings.TrimSpace(primary); clean != "" {
		ids = append(ids, clean)
	}
	for _, raw := range list {
		clean := strings.TrimSpace(raw)
		if clean == "" {
			return "", fmt.Errorf("%w: empty reference_id", adapter.ErrInvalidSpec)
		}
		if !slices.Contains(ids, clean) {
			ids = append(ids, clean)
		}
	}
	if len(ids) > 1 {
		return "", fmt.Errorf("%w: voice_create supports at most one audio reference_id", adapter.ErrInvalidSpec)
	}
	if len(ids) == 1 {
		return ids[0], nil
	}
	return "", nil
}

func validateArgumentURLs(region Region, extras []string, node any) error {
	switch v := node.(type) {
	case nil:
		return nil
	case map[string]any:
		for k, val := range v {
			if isURLPropertyKey(k) {
				s, ok := val.(string)
				if !ok || strings.TrimSpace(s) == "" || !region.validReferenceURL(strings.TrimSpace(s), extras) {
					return fmt.Errorf("%w: untrusted or invalid HTTPS URL in %s", adapter.ErrInvalidSpec, k)
				}
				continue
			}
			if s, ok := val.(string); ok && looksLikeURLString(s) {
				if !region.validReferenceURL(strings.TrimSpace(s), extras) {
					return fmt.Errorf("%w: untrusted or invalid HTTPS URL in %s", adapter.ErrInvalidSpec, k)
				}
				continue
			}
			if err := validateArgumentURLs(region, extras, val); err != nil {
				return err
			}
		}
	case []any:
		for _, item := range v {
			if err := validateArgumentURLs(region, extras, item); err != nil {
				return err
			}
		}
	}
	return nil
}

func isURLPropertyKey(key string) bool {
	lower := strings.ToLower(strings.TrimSpace(key))
	return lower == "url" || strings.HasSuffix(lower, "url") || strings.HasSuffix(lower, "_url")
}

func looksLikeURLString(raw string) bool {
	trimmed := strings.ToLower(strings.TrimSpace(raw))
	return strings.HasPrefix(trimmed, "http://") ||
		strings.HasPrefix(trimmed, "https://") ||
		strings.HasPrefix(trimmed, "ftp://") ||
		strings.HasPrefix(trimmed, "file://") ||
		strings.HasPrefix(trimmed, "data:") ||
		strings.HasPrefix(trimmed, "/v1/media/assets")
}

func buildVoiceCreatePayload(
	toolInfo mcpclient.ToolInfo,
	trace uuid.UUID,
	params VoiceCreateParams,
	tags []string,
	audioURL string,
) (map[string]any, error) {
	payload := make(map[string]any, 6)
	if len(params.Arguments) > 0 {
		maps.Copy(payload, params.Arguments)
	}
	if name := strings.TrimSpace(params.Name); name != "" {
		payload["name"] = name
	}
	if desc := strings.TrimSpace(params.Description); desc != "" {
		payload["description"] = desc
	}
	if len(tags) > 0 {
		payload["tags"] = tags
	}
	if audioURL != "" {
		assignSchemaAudioURL(toolInfo.InputSchema, payload, audioURL)
	}
	if len(payload) == 0 {
		return nil, fmt.Errorf("%w: voice_create requires parameters or an audio reference", adapter.ErrInvalidSpec)
	}
	if schemaAllowsProperty(toolInfo.InputSchema, "taskTraceId") {
		payload["taskTraceId"] = trace.String()
	}
	return payload, nil
}

func assignSchemaAudioURL(schema json.RawMessage, payload map[string]any, audioURL string) {
	props, strict := parseSchemaObjectProperties(schema)
	for _, candidate := range []string{"url", "audioUrl", "audio_url", "voiceUrl", "voice_url", "sampleUrl", "sample_url", "audio", "voice"} {
		if propRaw, exists := props[candidate]; exists {
			if schemaPropertyType(propRaw) == "string" || schemaPropertyType(propRaw) == "" {
				payload[candidate] = audioURL
				return
			}
		}
	}
	if resRaw, exists := props["resource"]; exists && schemaPropertyType(resRaw) == "object" {
		resProps, _ := parseSchemaObjectProperties(resRaw)
		key := "voice"
		for _, candidate := range []string{"voice", "audio", "url", "audioUrl"} {
			if _, ok := resProps[candidate]; ok {
				key = candidate
				break
			}
		}
		payload["resource"] = map[string]any{key: audioURL}
		return
	}
	if inRaw, exists := props["inputs"]; exists && schemaPropertyType(inRaw) == "array" {
		payload["inputs"] = []map[string]any{{
			"name":      "audio",
			"inputType": "URL",
			"url":       audioURL,
		}}
		return
	}
	if !strict || len(props) == 0 {
		payload["url"] = audioURL
	}
}

type uploadedMediaRef struct {
	url      string
	mimeType string
}

func (p *Provider) prepareAudioEditMedia(
	ctx context.Context,
	account string,
	sess extendedSession,
	trace uuid.UUID,
	inputs []AudioEditInput,
	refIDs []string,
) ([]map[string]any, []uploadedMediaRef, error) {
	region := sess.client.region
	extras := sess.client.extraMediaDomains

	toLoad := make([]string, 0, len(inputs)+len(refIDs))
	for _, in := range inputs {
		name := strings.TrimSpace(in.Name)
		if name == "" || strings.IndexFunc(name, unicode.IsControl) >= 0 {
			return nil, nil, fmt.Errorf("%w: audio_edit input name is required", adapter.ErrInvalidSpec)
		}
		inType := strings.TrimSpace(in.InputType)
		rawURL := strings.TrimSpace(in.URL)
		voiceID := strings.TrimSpace(in.VoiceID)
		refID := strings.TrimSpace(in.ReferenceID)

		if refID != "" {
			if rawURL != "" || voiceID != "" || (inType != "" && inType != "URL") {
				return nil, nil, fmt.Errorf("%w: audio_edit input with reference_id cannot also set url or voiceId", adapter.ErrInvalidSpec)
			}
			if !slices.Contains(toLoad, refID) {
				toLoad = append(toLoad, refID)
			}
			continue
		}
		if inType == "" {
			if voiceID != "" && rawURL == "" {
				inType = "VOICE_ID"
			} else {
				inType = "URL"
			}
		}
		switch inType {
		case "URL":
			if rawURL == "" || voiceID != "" || !region.validReferenceURL(rawURL, extras) {
				return nil, nil, fmt.Errorf("%w: audio_edit URL input requires a trusted HTTPS URL", adapter.ErrInvalidSpec)
			}
		case "VOICE_ID":
			if voiceID == "" || rawURL != "" || strings.IndexFunc(voiceID, unicode.IsControl) >= 0 {
				return nil, nil, fmt.Errorf("%w: audio_edit VOICE_ID input requires voiceId without url", adapter.ErrInvalidSpec)
			}
		default:
			return nil, nil, fmt.Errorf("%w: audio_edit inputType must be URL or VOICE_ID", adapter.ErrInvalidSpec)
		}
	}

	for _, rawID := range refIDs {
		cleanID := strings.TrimSpace(rawID)
		if cleanID == "" {
			return nil, nil, fmt.Errorf("%w: empty reference_id", adapter.ErrInvalidSpec)
		}
		if !slices.Contains(toLoad, cleanID) {
			toLoad = append(toLoad, cleanID)
		}
	}

	loaded := make(map[string]staging.AssetData, len(toLoad))
	for _, id := range toLoad {
		if p.assets == nil {
			return nil, nil, errors.New("kling: reference store unavailable")
		}
		asset, err := p.assets.Load(ctx, id)
		if err != nil {
			return nil, nil, err
		}
		if err := validateExtendedReference(asset); err != nil {
			return nil, nil, fmt.Errorf("%w: %w", adapter.ErrInvalidSpec, err)
		}
		loaded[id] = asset
	}

	uploaded := make(map[string]uploadedMediaRef, len(toLoad))
	for _, id := range toLoad {
		asset := loaded[id]
		u, err := sess.client.uploadExtended(ctx, account, sess.auth, trace, asset)
		if err != nil {
			return nil, nil, err
		}
		uploaded[id] = uploadedMediaRef{url: u, mimeType: asset.Meta.MimeType}
	}

	resolvedInputs := make([]map[string]any, 0, len(inputs))
	for _, in := range inputs {
		name := strings.TrimSpace(in.Name)
		if refID := strings.TrimSpace(in.ReferenceID); refID != "" {
			resolvedInputs = append(resolvedInputs, map[string]any{
				"name":      name,
				"inputType": "URL",
				"url":       uploaded[refID].url,
			})
			continue
		}
		inType := strings.TrimSpace(in.InputType)
		voiceID := strings.TrimSpace(in.VoiceID)
		rawURL := strings.TrimSpace(in.URL)
		if inType == "" {
			if voiceID != "" {
				inType = "VOICE_ID"
			} else {
				inType = "URL"
			}
		}
		if inType == "VOICE_ID" {
			resolvedInputs = append(resolvedInputs, map[string]any{
				"name":      name,
				"inputType": "VOICE_ID",
				"voiceId":   voiceID,
			})
		} else {
			resolvedInputs = append(resolvedInputs, map[string]any{
				"name":      name,
				"inputType": "URL",
				"url":       rawURL,
			})
		}
	}

	extraRefs := make([]uploadedMediaRef, 0, len(refIDs))
	for _, rawID := range refIDs {
		extraRefs = append(extraRefs, uploaded[strings.TrimSpace(rawID)])
	}
	return resolvedInputs, extraRefs, nil
}

func buildAudioEditPayload(
	toolInfo mcpclient.ToolInfo,
	trace uuid.UUID,
	params AudioEditParams,
	resolvedInputs []map[string]any,
	extraRefs []uploadedMediaRef,
) (map[string]any, string, error) {
	props, strict := parseSchemaObjectProperties(toolInfo.InputSchema)
	usesPluginEnvelope := false
	if argProp, ok := props["arguments"]; ok && schemaPropertyType(argProp) == "array" {
		usesPluginEnvelope = true
	} else if len(props) == 0 && (strings.TrimSpace(params.Model) != "" || len(resolvedInputs) > 0 || strings.TrimSpace(params.Prompt) != "") {
		usesPluginEnvelope = true
	}

	model := strings.TrimSpace(params.Model)
	journalModel := model
	if journalModel == "" {
		journalModel = ToolAudioEdit
	}

	if usesPluginEnvelope {
		argMap := make(map[string]string, len(params.Arguments)+1)
		if prompt := strings.TrimSpace(params.Prompt); prompt != "" {
			argMap["prompt"] = prompt
		}
		for k, v := range params.Arguments {
			cleanK := strings.TrimSpace(k)
			if cleanK == "" {
				continue
			}
			strVal, err := stringifyToolArg(cleanK, v)
			if err != nil {
				return nil, "", err
			}
			argMap[cleanK] = strVal
		}
		keys := make([]string, 0, len(argMap))
		for k := range argMap {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		argPairs := make([]map[string]string, 0, len(keys))
		for _, k := range keys {
			argPairs = append(argPairs, map[string]string{"name": k, "value": argMap[k]})
		}

		allInputs := slices.Clone(resolvedInputs)
		for idx, ref := range extraRefs {
			slot := defaultMediaSlotName(ref.mimeType, idx, len(extraRefs))
			allInputs = append(allInputs, map[string]any{
				"name":      slot,
				"inputType": "URL",
				"url":       ref.url,
			})
		}

		if model == "" && len(argPairs) == 0 && len(allInputs) == 0 {
			return nil, "", fmt.Errorf("%w: audio_edit requires model, prompt, arguments, inputs, or reference_ids", adapter.ErrInvalidSpec)
		}

		payload := make(map[string]any, 6)
		if model != "" {
			payload["model"] = model
		}
		if len(argPairs) > 0 {
			payload["arguments"] = argPairs
		}
		if len(allInputs) > 0 {
			payload["inputs"] = allInputs
		}
		if rationale := strings.TrimSpace(params.Rationale); rationale != "" && (!strict || hasProp(props, "rationale")) {
			payload["rationale"] = rationale
		}
		if wf := strings.TrimSpace(params.WorkflowSource); wf != "" && (!strict || hasProp(props, "workflowSource")) {
			payload["workflowSource"] = wf
		}
		if schemaAllowsProperty(toolInfo.InputSchema, "taskTraceId") {
			payload["taskTraceId"] = trace.String()
		}
		return payload, journalModel, nil
	}

	payload := make(map[string]any, len(params.Arguments)+6)
	if len(params.Arguments) > 0 {
		maps.Copy(payload, params.Arguments)
	}
	if model != "" && (!strict || hasProp(props, "model")) {
		payload["model"] = model
	}
	if prompt := strings.TrimSpace(params.Prompt); prompt != "" && (!strict || hasProp(props, "prompt")) {
		payload["prompt"] = prompt
	}
	if len(resolvedInputs) > 0 && (!strict || hasProp(props, "inputs")) {
		payload["inputs"] = resolvedInputs
	}
	if len(extraRefs) > 0 {
		assignSchemaAudioURL(toolInfo.InputSchema, payload, extraRefs[0].url)
	}
	if rationale := strings.TrimSpace(params.Rationale); rationale != "" && (!strict || hasProp(props, "rationale")) {
		payload["rationale"] = rationale
	}
	if wf := strings.TrimSpace(params.WorkflowSource); wf != "" && (!strict || hasProp(props, "workflowSource")) {
		payload["workflowSource"] = wf
	}
	if len(payload) == 0 {
		return nil, "", fmt.Errorf("%w: audio_edit requires parameters or media inputs", adapter.ErrInvalidSpec)
	}
	if schemaAllowsProperty(toolInfo.InputSchema, "taskTraceId") {
		payload["taskTraceId"] = trace.String()
	}
	return payload, journalModel, nil
}

func stringifyToolArg(key string, val any) (string, error) {
	switch v := val.(type) {
	case string:
		return v, nil
	case float64, float32, int, int64, int32, uint, uint64, bool, json.Number:
		return fmt.Sprint(v), nil
	default:
		return "", fmt.Errorf("%w: argument %q must be a scalar string, number, or boolean", adapter.ErrInvalidSpec, key)
	}
}

func defaultMediaSlotName(mimeType string, idx, total int) string {
	base := "audio"
	switch mimeType {
	case staging.MimeMP4:
		base = "video"
	case staging.MimePNG, staging.MimeJPEG:
		base = "image"
	}
	if total <= 1 {
		return base
	}
	return fmt.Sprintf("%s_%d", base, idx+1)
}

func hasProp(props map[string]json.RawMessage, name string) bool {
	_, ok := props[name]
	return ok
}

func schemaAllowsProperty(schema json.RawMessage, prop string) bool {
	props, strict := parseSchemaObjectProperties(schema)
	if len(props) == 0 {
		return !strict
	}
	if _, ok := props[prop]; ok {
		return true
	}
	return !strict
}

func parseSchemaObjectProperties(schema json.RawMessage) (map[string]json.RawMessage, bool) {
	trimmed := bytes.TrimSpace(schema)
	if len(trimmed) == 0 {
		return nil, false
	}
	var parsed struct {
		Properties           map[string]json.RawMessage `json:"properties"`
		AdditionalProperties json.RawMessage            `json:"additionalProperties"`
	}
	if err := json.Unmarshal(trimmed, &parsed); err != nil {
		return nil, false
	}
	strict := false
	if ap := bytes.TrimSpace(parsed.AdditionalProperties); len(ap) > 0 && bytes.Equal(ap, []byte("false")) {
		strict = true
	}
	return parsed.Properties, strict
}

func schemaPropertyType(prop json.RawMessage) string {
	var parsed struct {
		Type any `json:"type"`
	}
	if err := json.Unmarshal(bytes.TrimSpace(prop), &parsed); err != nil {
		return ""
	}
	if s, ok := parsed.Type.(string); ok {
		return strings.ToLower(strings.TrimSpace(s))
	}
	return ""
}
