package kling

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"unicode"

	"github.com/google/uuid"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/mcpclient"
	"github.com/HuangYuChuh/difflo/internal/staging"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

const (
	ToolElementList       = "element_list"
	ToolElementGet        = "element_get"
	ToolElementCreate     = "element_create"
	ToolElementUpdate     = "element_update"
	ToolElementDelete     = "element_delete"
	ToolMotionLibraryList = "motion_library_list"
	ToolVoiceList         = "voice_list"
	ToolVoiceCreate       = "voice_create"
	ToolAudioEdit         = "audio_edit"
)

var (
	ErrToolUnavailable       = errors.New("kling: tool unavailable for account")
	ErrAuthorizationRequired = errors.New("kling: required OAuth authorization missing")
	ErrResourceNotFound      = errors.New("kling: requested resource not found")
)

var mutatingExtendedTools = []string{
	ToolElementCreate,
	ToolElementUpdate,
	ToolElementDelete,
	ToolVoiceCreate,
	ToolAudioEdit,
}

type extendedToolSpec struct {
	requiredScope string
	idempotent    bool
}

var extendedToolSpecs = map[string]extendedToolSpec{
	ToolElementList:       {requiredScope: "generation.read", idempotent: true},
	ToolElementGet:        {requiredScope: "generation.read", idempotent: true},
	ToolElementCreate:     {requiredScope: GenerationScopes, idempotent: false},
	ToolElementUpdate:     {requiredScope: GenerationScopes, idempotent: false},
	ToolElementDelete:     {requiredScope: GenerationScopes, idempotent: false},
	ToolMotionLibraryList: {requiredScope: "generation.read", idempotent: true},
	ToolVoiceList:         {requiredScope: "generation.read", idempotent: true},
	ToolVoiceCreate:       {requiredScope: GenerationScopes, idempotent: false},
	ToolAudioEdit:         {requiredScope: GenerationScopes, idempotent: false},
}

type AccountTool struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	InputSchema json.RawMessage `json:"inputSchema,omitempty"`
}

type ElementSecondaryInput struct {
	Name      string `json:"name"`
	InputType string `json:"inputType"`
	URL       string `json:"url,omitempty"`
	VoiceID   string `json:"voiceId,omitempty"`
}

type ElementResource struct {
	Cover     string                  `json:"cover,omitempty"`
	Secondary []ElementSecondaryInput `json:"secondary,omitempty"`
	Video     string                  `json:"video,omitempty"`
	Voice     string                  `json:"voice,omitempty"`
}

type ElementUpsertParams struct {
	ID               string           `json:"id,omitempty"`
	Name             string           `json:"name,omitempty"`
	Description      string           `json:"description,omitempty"`
	Resource         *ElementResource `json:"resource,omitempty"`
	Tags             []string         `json:"tags,omitempty"`
	ReferenceIDs     []string         `json:"reference_ids,omitempty"`
	VoiceReferenceID string           `json:"voice_reference_id,omitempty"`
	TaskTraceID      string           `json:"taskTraceId,omitempty"`
}

type extendedSession struct {
	client  accountClient
	auth    authorization
	binding string
}

func (p *Provider) openExtendedSession(ctx context.Context, account, requiredScope string) (extendedSession, error) {
	c, err := p.account(account)
	if err != nil {
		return extendedSession{}, err
	}
	if requiredScope == GenerationScopes && !c.region.GenerationReady() {
		return extendedSession{}, fmt.Errorf("%w: kling generation unavailable in this region", ErrToolUnavailable)
	}
	b, err := c.accessFor(ctx, account, requiredScope)
	if err != nil {
		return extendedSession{}, classifyAccessError(err)
	}
	if !hasScopes(b.Scope, requiredScope) && !(b.Scope == "" && hasScopes(b.RequestedScope, requiredScope)) {
		return extendedSession{}, fmt.Errorf("%w: missing required OAuth scope", ErrAuthorizationRequired)
	}
	subjectBinding := c.store.BindingID(c.prefix, b.Subject)
	if c.binding == "" {
		refreshed, refErr := p.refreshBindingIfUnbound(account, c.region, subjectBinding)
		if refErr != nil {
			return extendedSession{}, refErr
		}
		c.binding = refreshed
	}
	if c.binding == "" || c.binding != subjectBinding {
		return extendedSession{}, ErrJournalAffinity
	}
	return extendedSession{client: c, auth: b, binding: c.binding}, nil
}

func classifyAccessError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrJournalAffinity) || errors.Is(err, adapter.ErrReceiptIdentity) {
		return err
	}
	var tokenErr *mcpclient.TokenError
	var httpErr *mcpclient.HTTPError
	if errors.Is(err, mcpclient.ErrTokenMissing) || errors.Is(err, mcpclient.ErrTokenExpired) || errors.As(err, &tokenErr) {
		return fmt.Errorf("%w: %s", ErrAuthorizationRequired, vault.Redact(err.Error()))
	}
	if errors.As(err, &httpErr) && (httpErr.StatusCode == http.StatusUnauthorized || httpErr.StatusCode == http.StatusForbidden) {
		return fmt.Errorf("%w: %s", ErrAuthorizationRequired, vault.Redact(err.Error()))
	}
	msg := err.Error()
	if strings.Contains(msg, "--allow-generation") || strings.Contains(msg, "missing required OAuth permissions") {
		return fmt.Errorf("%w: %s", ErrAuthorizationRequired, vault.Redact(msg))
	}
	return errors.New(vault.Redact(msg))
}

func (p *Provider) loadAccountTools(ctx context.Context, account string, sess extendedSession, forceRefresh bool) ([]mcpclient.ToolInfo, error) {
	key := capabilityCacheKey{
		account:  account,
		binding:  sess.binding,
		region:   sess.client.region,
		resource: sess.auth.Resource,
	}
	if !forceRefresh {
		if cached, hit := p.cache.getToolsList(key); hit {
			return cached, nil
		}
	}
	tools, err := sess.auth.remote.ListTools(ctx, account, sess.auth.AccessToken)
	if err != nil {
		return nil, p.classifyExtendedCallError(account, err)
	}
	p.cache.setToolsList(key, tools)
	return tools, nil
}

func (p *Provider) requireExtendedTool(ctx context.Context, account string, sess extendedSession, toolName string) (mcpclient.ToolInfo, error) {
	key := capabilityCacheKey{
		account:  account,
		binding:  sess.binding,
		region:   sess.client.region,
		resource: sess.auth.Resource,
	}
	tools, hit := p.cache.getToolsList(key)
	if hit {
		if info, ok := findToolInfo(tools, toolName); ok {
			return info, nil
		}
	}
	fresh, err := p.loadAccountTools(ctx, account, sess, true)
	if err != nil {
		return mcpclient.ToolInfo{}, err
	}
	if info, ok := findToolInfo(fresh, toolName); ok {
		return info, nil
	}
	return mcpclient.ToolInfo{}, fmt.Errorf("%w: account %q does not expose %s", ErrToolUnavailable, account, toolName)
}

func findToolInfo(tools []mcpclient.ToolInfo, name string) (mcpclient.ToolInfo, bool) {
	for _, t := range tools {
		if t.Name == name {
			return t, true
		}
	}
	return mcpclient.ToolInfo{}, false
}

func (p *Provider) classifyExtendedCallError(account string, err error) error {
	if err == nil {
		return nil
	}
	var httpErr *mcpclient.HTTPError
	if errors.As(err, &httpErr) && httpErr != nil {
		if httpErr.StatusCode == http.StatusUnauthorized || httpErr.StatusCode == http.StatusForbidden {
			p.cache.invalidateAccount(account)
			return fmt.Errorf("%w: upstream HTTP %d", ErrAuthorizationRequired, httpErr.StatusCode)
		}
		return fmt.Errorf("kling upstream HTTP %d: %s", httpErr.StatusCode, vault.Redact(strings.TrimSpace(httpErr.Body)))
	}
	var rpcErr *mcpclient.RPCError
	if errors.As(err, &rpcErr) && rpcErr != nil {
		cleanMsg := vault.Redact(strings.TrimSpace(rpcErr.Message))
		if rpcErr.Code == jsonRPCInvalidParams {
			return fmt.Errorf("%w: %s", adapter.ErrInvalidSpec, cleanMsg)
		}
		if isUpstreamNotFoundError(rpcErr) {
			return fmt.Errorf("%w: %s", ErrResourceNotFound, cleanMsg)
		}
		if isUpstreamAuthError(rpcErr) {
			p.cache.invalidateAccount(account)
			return fmt.Errorf("%w: %s", ErrAuthorizationRequired, cleanMsg)
		}
		if isUpstreamToolUnavailableError(rpcErr) {
			p.cache.invalidateAccount(account)
			return fmt.Errorf("%w: %s", ErrToolUnavailable, cleanMsg)
		}
		return errors.New(vault.Redact(rpcErr.Error()))
	}
	return errors.New(vault.Redact(err.Error()))
}

func isUpstreamNotFoundError(rpcErr *mcpclient.RPCError) bool {
	for _, candidate := range [][]byte{[]byte(rpcErr.Message), rpcErr.StructuredContent} {
		ev := inspectPayloadBytes(candidate)
		for _, c := range ev.codes {
			lower := strings.ToLower(strings.TrimSpace(c))
			if lower == "404" || lower == "not_found" || strings.HasSuffix(lower, ".notfound") || strings.HasSuffix(lower, "_not_found") {
				return true
			}
		}
		for _, m := range append(ev.messages, ev.plainText) {
			lower := strings.ToLower(strings.TrimSpace(m))
			if strings.Contains(lower, "element not found") || strings.Contains(lower, "voice not found") || strings.Contains(lower, "resource not found") {
				return true
			}
		}
	}
	return false
}

func isUpstreamAuthError(rpcErr *mcpclient.RPCError) bool {
	for _, candidate := range [][]byte{[]byte(rpcErr.Message), rpcErr.StructuredContent} {
		ev := inspectPayloadBytes(candidate)
		for _, c := range ev.codes {
			k := classifyRejectionCode(c)
			if k == rejectUnauthorized || k == rejectEntitlement {
				return true
			}
		}
	}
	return false
}

func isUpstreamToolUnavailableError(rpcErr *mcpclient.RPCError) bool {
	lower := strings.ToLower(strings.TrimSpace(rpcErr.Message))
	return strings.Contains(lower, "unknown tool") || strings.Contains(lower, "tool not found") || strings.Contains(lower, "tool_not_allowed")
}

func resolveTaskTraceID(optional ...string) (uuid.UUID, error) {
	var raw string
	if len(optional) > 0 {
		raw = strings.TrimSpace(optional[0])
	}
	if raw == "" {
		return uuid.NewV7()
	}
	parsed, err := uuid.Parse(raw)
	if err != nil || parsed.Version() != 7 || parsed.Variant() != uuid.RFC4122 {
		return uuid.Nil, fmt.Errorf("%w: taskTraceId must be an RFC 4122 UUIDv7", adapter.ErrInvalidSpec)
	}
	return parsed, nil
}

func validateResourceIdentifier(label, raw string) (string, error) {
	clean := strings.TrimSpace(raw)
	if clean == "" || clean != raw && strings.IndexFunc(raw, unicode.IsControl) >= 0 ||
		strings.IndexFunc(clean, func(r rune) bool { return unicode.IsControl(r) || unicode.IsSpace(r) }) >= 0 {
		return "", fmt.Errorf("%w: invalid %s", adapter.ErrInvalidSpec, label)
	}
	return clean, nil
}

// ListAccountTools returns the account's live or cached MCP tools/list definitions with redacted text and schema fields.
func (p *Provider) ListAccountTools(ctx context.Context, account string) ([]AccountTool, error) {
	sess, err := p.openExtendedSession(ctx, account, "generation.read")
	if err != nil {
		return nil, err
	}
	tools, err := p.loadAccountTools(ctx, account, sess, false)
	if err != nil {
		return nil, err
	}
	out := make([]AccountTool, len(tools))
	for i, t := range tools {
		out[i] = AccountTool{
			Name:        vault.Redact(strings.TrimSpace(t.Name)),
			Description: vault.Redact(strings.TrimSpace(t.Description)),
			InputSchema: sanitizeJSONRaw(t.InputSchema),
		}
	}
	return out, nil
}

// ListElements invokes Kling's element_list tool after checking live/cached tools/list availability.
func (p *Provider) ListElements(ctx context.Context, account string, taskTraceID ...string) (json.RawMessage, error) {
	return p.callSimpleExtendedTool(ctx, account, ToolElementList, nil, taskTraceID...)
}

// GetElement invokes Kling's element_get tool for elementID.
func (p *Provider) GetElement(ctx context.Context, account, elementID string, taskTraceID ...string) (json.RawMessage, error) {
	cleanID, err := validateResourceIdentifier("element id", elementID)
	if err != nil {
		return nil, err
	}
	return p.callSimpleExtendedTool(ctx, account, ToolElementGet, map[string]any{"id": cleanID}, taskTraceID...)
}

// DeleteElement invokes Kling's element_delete tool for elementID (requires generation.create, never auto-retried).
func (p *Provider) DeleteElement(ctx context.Context, account, elementID string, taskTraceID ...string) (json.RawMessage, error) {
	cleanID, err := validateResourceIdentifier("element id", elementID)
	if err != nil {
		return nil, err
	}
	return p.callSimpleExtendedTool(ctx, account, ToolElementDelete, map[string]any{"id": cleanID}, taskTraceID...)
}

// ListMotions invokes Kling's motion_library_list tool after checking live/cached tools/list availability.
func (p *Provider) ListMotions(ctx context.Context, account string, taskTraceID ...string) (json.RawMessage, error) {
	return p.callSimpleExtendedTool(ctx, account, ToolMotionLibraryList, nil, taskTraceID...)
}

// CreateElement invokes Kling's element_create tool with staged reference_ids upload and SSRF-safe URL validation.
func (p *Provider) CreateElement(ctx context.Context, account string, params ElementUpsertParams) (json.RawMessage, error) {
	if strings.TrimSpace(params.ID) != "" {
		return nil, fmt.Errorf("%w: element_create does not accept id", adapter.ErrInvalidSpec)
	}
	if strings.TrimSpace(params.Name) == "" {
		return nil, fmt.Errorf("%w: element name is required", adapter.ErrInvalidSpec)
	}
	return p.upsertElement(ctx, account, ToolElementCreate, params, true)
}

// UpdateElement invokes Kling's element_update tool with staged reference_ids upload and SSRF-safe URL validation.
func (p *Provider) UpdateElement(ctx context.Context, account string, params ElementUpsertParams) (json.RawMessage, error) {
	cleanID, err := validateResourceIdentifier("element id", params.ID)
	if err != nil {
		return nil, err
	}
	params.ID = cleanID
	hasField := strings.TrimSpace(params.Name) != "" ||
		strings.TrimSpace(params.Description) != "" ||
		len(params.Tags) > 0 ||
		params.Resource != nil ||
		len(params.ReferenceIDs) > 0 ||
		strings.TrimSpace(params.VoiceReferenceID) != ""
	if !hasField {
		return nil, fmt.Errorf("%w: element_update requires at least one updated field", adapter.ErrInvalidSpec)
	}
	return p.upsertElement(ctx, account, ToolElementUpdate, params, false)
}

func (p *Provider) callSimpleExtendedTool(ctx context.Context, account, toolName string, baseArgs map[string]any, taskTraceID ...string) (json.RawMessage, error) {
	trace, err := resolveTaskTraceID(taskTraceID...)
	if err != nil {
		return nil, err
	}
	spec := extendedToolSpecs[toolName]
	sess, err := p.openExtendedSession(ctx, account, spec.requiredScope)
	if err != nil {
		return nil, err
	}
	toolInfo, err := p.requireExtendedTool(ctx, account, sess, toolName)
	if err != nil {
		return nil, err
	}
	args := make(map[string]any, len(baseArgs)+1)
	for k, v := range baseArgs {
		args[k] = v
	}
	if schemaAllowsProperty(toolInfo.InputSchema, "taskTraceId") {
		args["taskTraceId"] = trace.String()
	}
	raw, err := sess.auth.remote.CallTool(ctx, account, sess.auth.AccessToken, toolName, args)
	if err != nil {
		return nil, p.classifyExtendedCallError(account, err)
	}
	return sanitizeJSONRaw(raw), nil
}

func (p *Provider) upsertElement(ctx context.Context, account, toolName string, params ElementUpsertParams, requireMedia bool) (json.RawMessage, error) {
	trace, err := resolveTaskTraceID(params.TaskTraceID)
	if err != nil {
		return nil, err
	}
	cleanedTags, err := sanitizeTagList(params.Tags)
	if err != nil {
		return nil, err
	}
	sess, err := p.openExtendedSession(ctx, account, GenerationScopes)
	if err != nil {
		return nil, err
	}
	toolInfo, err := p.requireExtendedTool(ctx, account, sess, toolName)
	if err != nil {
		return nil, err
	}
	resource, err := p.buildElementResource(ctx, account, sess, trace, params.Resource, params.ReferenceIDs, params.VoiceReferenceID, requireMedia)
	if err != nil {
		return nil, err
	}

	args := make(map[string]any, 6)
	if params.ID != "" {
		args["id"] = params.ID
	}
	if name := strings.TrimSpace(params.Name); name != "" {
		args["name"] = name
	}
	if desc := strings.TrimSpace(params.Description); desc != "" {
		args["description"] = desc
	}
	if len(resource) > 0 {
		args["resource"] = resource
	}
	if len(cleanedTags) > 0 {
		args["tags"] = cleanedTags
	}
	if schemaAllowsProperty(toolInfo.InputSchema, "taskTraceId") {
		args["taskTraceId"] = trace.String()
	}

	raw, err := sess.auth.remote.CallTool(ctx, account, sess.auth.AccessToken, toolName, args)
	if err != nil {
		return nil, p.classifyExtendedCallError(account, err)
	}
	return sanitizeJSONRaw(raw), nil
}

func sanitizeTagList(tags []string) ([]string, error) {
	if len(tags) == 0 {
		return nil, nil
	}
	out := make([]string, 0, len(tags))
	for _, raw := range tags {
		clean := strings.TrimSpace(raw)
		if clean == "" || strings.IndexFunc(clean, unicode.IsControl) >= 0 {
			return nil, fmt.Errorf("%w: element tag must be non-empty without control characters", adapter.ErrInvalidSpec)
		}
		if !slices.Contains(out, clean) {
			out = append(out, clean)
		}
	}
	return out, nil
}

func (p *Provider) buildElementResource(
	ctx context.Context,
	account string,
	sess extendedSession,
	trace uuid.UUID,
	in *ElementResource,
	refIDs []string,
	voiceRefID string,
	requireMedia bool,
) (map[string]any, error) {
	var (
		cover     string
		video     string
		voice     string
		secondary []ElementSecondaryInput
	)
	region := sess.client.region
	extras := sess.client.extraMediaDomains

	if in != nil {
		cover = strings.TrimSpace(in.Cover)
		video = strings.TrimSpace(in.Video)
		voice = strings.TrimSpace(in.Voice)
		if cover != "" && !region.validReferenceURL(cover, extras) {
			return nil, fmt.Errorf("%w: untrusted or invalid element cover URL", adapter.ErrInvalidSpec)
		}
		if video != "" && !region.validReferenceURL(video, extras) {
			return nil, fmt.Errorf("%w: untrusted or invalid element video URL", adapter.ErrInvalidSpec)
		}
		if voice != "" && !region.validReferenceURL(voice, extras) {
			return nil, fmt.Errorf("%w: untrusted or invalid element voice URL", adapter.ErrInvalidSpec)
		}
		for _, item := range in.Secondary {
			cleaned, err := validateSecondaryItem(region, extras, item)
			if err != nil {
				return nil, err
			}
			secondary = append(secondary, cleaned)
		}
	}

	type stagedEntry struct {
		id   string
		data staging.AssetData
	}
	var (
		loadedImages []stagedEntry
		loadedVideos []stagedEntry
		loadedAudios []stagedEntry
	)
	loadAsset := func(rawID string) (stagedEntry, error) {
		cleanID := strings.TrimSpace(rawID)
		if cleanID == "" {
			return stagedEntry{}, fmt.Errorf("%w: empty reference_id", adapter.ErrInvalidSpec)
		}
		if p.assets == nil {
			return stagedEntry{}, errors.New("kling: reference store unavailable")
		}
		asset, err := p.assets.Load(ctx, cleanID)
		if err != nil {
			return stagedEntry{}, err
		}
		if err := validateExtendedReference(asset); err != nil {
			return stagedEntry{}, fmt.Errorf("%w: %w", adapter.ErrInvalidSpec, err)
		}
		return stagedEntry{id: cleanID, data: asset}, nil
	}

	for _, rawID := range refIDs {
		entry, err := loadAsset(rawID)
		if err != nil {
			return nil, err
		}
		switch entry.data.Meta.MimeType {
		case staging.MimePNG, staging.MimeJPEG:
			loadedImages = append(loadedImages, entry)
		case staging.MimeMP4:
			loadedVideos = append(loadedVideos, entry)
		case staging.MimeMP3, staging.MimeWAV:
			loadedAudios = append(loadedAudios, entry)
		default:
			return nil, fmt.Errorf("%w: %w", adapter.ErrInvalidSpec, staging.ErrUnsupportedFormat)
		}
	}
	if cleanVoiceRef := strings.TrimSpace(voiceRefID); cleanVoiceRef != "" {
		entry, err := loadAsset(cleanVoiceRef)
		if err != nil {
			return nil, err
		}
		if entry.data.Meta.MimeType != staging.MimeMP3 && entry.data.Meta.MimeType != staging.MimeWAV {
			return nil, fmt.Errorf("%w: voice_reference_id must reference an MP3 or WAV audio asset", adapter.ErrInvalidSpec)
		}
		loadedAudios = append(loadedAudios, entry)
	}

	if len(loadedVideos) > 1 || (len(loadedVideos) == 1 && video != "") {
		return nil, fmt.Errorf("%w: element supports at most one video reference", adapter.ErrInvalidSpec)
	}
	if len(loadedAudios) > 1 || (len(loadedAudios) == 1 && voice != "") {
		return nil, fmt.Errorf("%w: element supports at most one voice audio reference", adapter.ErrInvalidSpec)
	}

	willHaveVideo := video != "" || len(loadedVideos) > 0
	projectedSecondary := len(secondary) + len(loadedImages)
	if cover == "" && len(loadedImages) > 0 {
		projectedSecondary--
	}
	willHaveImage := cover != "" || len(secondary) > 0 || len(loadedImages) > 0

	if willHaveVideo && willHaveImage {
		return nil, fmt.Errorf("%w: element resource must specify either video or cover+secondary, not both", adapter.ErrInvalidSpec)
	}
	if requireMedia && willHaveImage && cover == "" && len(loadedImages) == 0 {
		return nil, fmt.Errorf("%w: element cover is required when secondary images are provided", adapter.ErrInvalidSpec)
	}
	if projectedSecondary > 3 {
		return nil, fmt.Errorf("%w: element resource supports at most 3 secondary inputs", adapter.ErrInvalidSpec)
	}
	if requireMedia && !willHaveVideo && !willHaveImage {
		return nil, fmt.Errorf("%w: element_create requires resource or reference_ids", adapter.ErrInvalidSpec)
	}
	if !willHaveVideo && !willHaveImage && voice == "" && len(loadedAudios) == 0 {
		return nil, nil
	}

	uploadedByID := make(map[string]string, len(loadedImages)+len(loadedVideos)+len(loadedAudios))
	uploadOnce := func(entry stagedEntry) (string, error) {
		if u, ok := uploadedByID[entry.id]; ok {
			return u, nil
		}
		u, err := sess.client.uploadExtended(ctx, account, sess.auth, trace, entry.data)
		if err != nil {
			return "", err
		}
		uploadedByID[entry.id] = u
		return u, nil
	}

	for _, img := range loadedImages {
		u, err := uploadOnce(img)
		if err != nil {
			return nil, err
		}
		if cover == "" {
			cover = u
			continue
		}
		name := fmt.Sprintf("secondary_%d", len(secondary)+1)
		secondary = append(secondary, ElementSecondaryInput{
			Name:      name,
			InputType: "URL",
			URL:       u,
		})
	}
	if len(loadedVideos) == 1 {
		u, err := uploadOnce(loadedVideos[0])
		if err != nil {
			return nil, err
		}
		video = u
	}
	if len(loadedAudios) == 1 {
		u, err := uploadOnce(loadedAudios[0])
		if err != nil {
			return nil, err
		}
		voice = u
	}

	out := make(map[string]any, 4)
	if cover != "" {
		out["cover"] = cover
	}
	if len(secondary) > 0 {
		items := make([]map[string]any, 0, len(secondary))
		for _, item := range secondary {
			entry := map[string]any{
				"name":      item.Name,
				"inputType": item.InputType,
			}
			if item.InputType == "URL" {
				entry["url"] = item.URL
			} else {
				entry["voiceId"] = item.VoiceID
			}
			items = append(items, entry)
		}
		out["secondary"] = items
	}
	if video != "" {
		out["video"] = video
	}
	if voice != "" {
		out["voice"] = voice
	}
	return out, nil
}

func validateSecondaryItem(region Region, extras []string, item ElementSecondaryInput) (ElementSecondaryInput, error) {
	name := strings.TrimSpace(item.Name)
	inputType := strings.TrimSpace(item.InputType)
	rawURL := strings.TrimSpace(item.URL)
	voiceID := strings.TrimSpace(item.VoiceID)
	if name == "" || strings.IndexFunc(name, unicode.IsControl) >= 0 {
		return ElementSecondaryInput{}, fmt.Errorf("%w: secondary input name is required", adapter.ErrInvalidSpec)
	}
	switch inputType {
	case "URL":
		if rawURL == "" || voiceID != "" || !region.validReferenceURL(rawURL, extras) {
			return ElementSecondaryInput{}, fmt.Errorf("%w: secondary URL input requires a trusted HTTPS URL without voiceId", adapter.ErrInvalidSpec)
		}
	case "VOICE_ID":
		if voiceID == "" || rawURL != "" || strings.IndexFunc(voiceID, unicode.IsControl) >= 0 {
			return ElementSecondaryInput{}, fmt.Errorf("%w: secondary VOICE_ID input requires voiceId without url", adapter.ErrInvalidSpec)
		}
	default:
		return ElementSecondaryInput{}, fmt.Errorf("%w: secondary inputType must be URL or VOICE_ID", adapter.ErrInvalidSpec)
	}
	return ElementSecondaryInput{
		Name:      name,
		InputType: inputType,
		URL:       rawURL,
		VoiceID:   voiceID,
	}, nil
}

func sanitizeJSONRaw(raw json.RawMessage) json.RawMessage {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	var val any
	if err := dec.Decode(&val); err != nil {
		return nil
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return nil
	}
	encoded, err := json.Marshal(redactJSONNode(val))
	if err != nil {
		return nil
	}
	return encoded
}

func redactJSONNode(node any) any {
	switch v := node.(type) {
	case string:
		return vault.Redact(v)
	case []any:
		out := make([]any, len(v))
		for i, item := range v {
			out[i] = redactJSONNode(item)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(v))
		for k, item := range v {
			out[vault.Redact(k)] = redactJSONNode(item)
		}
		return out
	default:
		return node
	}
}
