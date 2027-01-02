# Kling official Remote MCP adapter reference

This reference defines the operational rules for Difflo's Kling adapter (`provider: kling`, `channel: official_mcp`) in `internal/adapter/kling/`, `internal/app/kling_catalog.go`, `internal/app/kling_oauth_manager.go`, `internal/app/kling_tools.go`, `internal/gateway/kling_tools.go`, and `internal/mcp/kling_tools.go`.

Read `docs/architecture.md` for the two-phase job state machine and shadow credit ledger. Read `docs/fixtures/kling/README.md` for sanitized China and Global JSON contract samples, OAuth login stage codes, per-job credit accounting tables, and `-tags klinglive` verification commands.

## Regional endpoints and proxy policy

Kling accounts connect exclusively through official Remote MCP endpoints (`channel: official_mcp`) and require an explicit region (`cn` or `global`):

- `cn` targets `https://klingai.com/mcp/plugin` on pinned origin `https://klingai.com` and connects directly without a system proxy by default.
- `global` targets `https://kling.ai/mcp/plugin` on pinned origin `https://kling.ai` and honors `HTTP_PROXY`, `HTTPS_PROXY`, and `NO_PROXY` by default.
- `providers.kling.bypass_proxy` overrides the regional proxy default when set (`true` forces direct connections in both regions, and `false` enables environment proxy evaluation in both regions).
- `config.Load` rejects custom `base_url` and `providers.kling.endpoint` overrides because Kling origins are fixed per region.
- `regionalTransport` in `internal/adapter/kling/region.go` rejects any request outside the pinned regional origin, blocks HTTP redirects, and enforces a minimum 286 ms interval between MCP requests per account.
- Existing OAuth grants and unexpired pending logins issued against legacy `/mcp` continue running on their original regional `/mcp` resource URL without re-login. Each resource maintains its own MCP session while sharing the client's rate limiter. Failed requests never fail over between `/mcp/plugin` and `/mcp` or across regions.

## OAuth consent and scope boundaries

Credentials are isolated per `(region, account)` in the AES-256-GCM vault under `kling/oauth/<region>/<account>` with pending PKCE sessions under `kling/oauth_pending/<region>/<account>`:

- Default login (`difflo auth kling-login` and `/console` web OAuth without generation enabled) requests read-only scopes `generation.read` and `account.credit.read` under client name `Difflo Read Only`.
- Image, video, and audio generation, `file_upload`, 4.5 Preview draft finalization, and mutating extended tools require explicit `generation.create` OAuth consent (`difflo auth kling-login --allow-generation` or `allow_generation: true` in `/console`, registered as `Difflo Media`).
- Read-only logins and OAuth token refreshes never escalate granted scopes. `Client.accessFor` verifies that the stored token carries the required scope before opening a session.
- Deleting a token (`difflo auth delete --key kling/oauth/<region>/<account>`) preserves the encrypted identity binding (`kling/binding/<region>/<account>`) keyed by `master.key`. The original Kling user can log in again under the same local account ID, while a different Kling user ID is rejected. Within a single region, Difflo enables at most one local account alias per Kling user identity.

## Draft finalization and audio pre-checks

### Kling 4.5 Preview draft finalization

Submitting `kling-video-v4_5_preview` with `resolution: "480p"` creates an independently billed draft video job. Omitting `resolution` lets Kling default to `1080p`. Polling, downloading, or reconciling a completed `480p` draft never upgrades it automatically.

Upgrading a completed single-work `480p` text-to-video or image-to-video draft to a paid `1080p` final video (`draft_to_final_video`) requires a separate explicit confirmation:

- REST: `POST /v1/media/jobs/{job_id}/finalize` with JSON body `{"confirm": true}`.
- MCP: `finalize_video_job` with `{"job_id": "<draft_job_id>", "confirm": true}`.
- Console test page: `POST /console/api/kling/test-jobs/{job_id}/finalize` with `{"confirm": true}`.

During finalization preparation (`internal/adapter/kling/finalize.go` and `internal/app/finalize.go`), Difflo verifies the original `SubmitJournal` entry, original `(region, account)` and `BindingID`, `generation.create` scope, and live `query_tasks` output (`sampleInfo.isExpired == false`, `canUpscaleFinal == true`, and a non-empty `workRef`). Difflo builds `source_work` strictly from the live `workRef` on the original account and rejects caller-supplied `workRef`, prompt, or media overrides. Repeated confirmations deduplicate onto the same local finalization job ID.

### Audio generation pre-checks

Audio generation (`kind: "audio"`, `text_to_audio`, model `kling-audio-v1_0` in `fast` or `pro` mode via `POST /v1/media/jobs` or MCP `submit_audio_job`) is gated per account by Kling. During `Prepare`, `internal/adapter/kling/prepare.go` checks `generation.create` consent, verifies that `text_to_audio` is present in the account's `tools/list`, and validates the model and parameters against `who_am_i` (`ModelCatalog.PlanTool`) before uploading any asset or calling upstream submission. Persisted outputs (`audio_mp3` or `audio_wav`, maximum 100 MiB) must pass MP3 or WAV magic-byte checks.

## Extended creation tools and account routing

Difflo exposes Kling's extended creation tools across dedicated REST subroutes and Dual-Mode MCP (`stdio` and Streamable HTTP `/mcp`) through `Runtime.KlingTools` (`KlingToolsService` in `internal/app/kling_tools.go`) without adding provider-specific fields to `domain.JobSpec`.

### Tool inventory and OAuth scopes

- Tool catalog inspection (`generation.read`):
  - REST `GET /v1/providers/kling/tools` (optional `?account_id=<id>`) returns sanitized `name`, `description`, and `inputSchema` definitions from the account's `tools/list`.
- Read-only extended tools (`generation.read`, included in `IdempotentTools` so an expired MCP session `404` re-handshakes once):
  - `element_list`: REST `GET /v1/providers/kling/elements`, MCP `element_list`.
  - `element_get`: REST `GET /v1/providers/kling/elements/{element_id}`, MCP `element_get`.
  - `motion_library_list`: REST `GET /v1/providers/kling/motions`, MCP `motion_library_list`.
  - `voice_list`: REST `GET /v1/providers/kling/voices`, MCP `voice_list`.
- Non-idempotent mutating and paid extended tools (`generation.create`, excluded from `IdempotentTools` and never auto-retried on network timeout or HTTP `404`):
  - `element_create`: REST `POST /v1/providers/kling/elements`, MCP `element_create` (supports staged `reference_ids` and `voice_reference_id` uploaded via `file_upload`, or validated public HTTPS URLs).
  - `element_update`: REST `PATCH /v1/providers/kling/elements/{element_id}` and `PUT /v1/providers/kling/elements/{element_id}`, MCP `element_update`.
  - `element_delete`: REST `DELETE /v1/providers/kling/elements/{element_id}`, MCP `element_delete`.
  - `voice_create`: REST `POST /v1/providers/kling/voices`, MCP `voice_create` (supports staged audio `reference_id`, validated HTTPS URL, or schema-driven arguments).
  - `audio_edit`: REST `POST /v1/providers/kling/audio-edit`, MCP `audio_edit` (protected by `SubmitJournal` idempotency locking, pre-commit error classification, and normalized `generationId` / `upstream_job_id` receipt persistence).

### Dynamic `tools/list` gating and account resolution

- Each extended tool call checks the target account's live or 60s-cached `tools/list` (`requireExtendedTool`). If the cached list omits the tool, Difflo forces one live `tools/list` refresh before returning HTTP `403` (`tool_unavailable`).
- When the caller omits `taskTraceId`, Difflo generates an RFC 4122 UUIDv7 trace ID automatically.
- Account routing in `KlingToolsService.resolveAccount`:
  - When `account_id` is provided, Difflo routes to that account if enabled, returns HTTP `400` (`invalid_request`) if disabled, and returns HTTP `404` (`not_found`) if unknown.
  - When `account_id` is omitted, Difflo auto-selects the sole enabled Kling account when exactly one is enabled, returns HTTP `503` (`service_unavailable`) when zero Kling accounts are enabled, and returns HTTP `400` (`invalid_request`) requiring explicit `account_id` when two or more Kling accounts are enabled.
- Every REST and MCP extended tool invocation writes a sanitized entry to the unified SQLite request log (`provider: "kling"`, `source: "api"` or `"mcp"`).

## SSRF-safe dynamic CDN media validation

Kling MCP responses return dynamic regional and global CDN hosts for `file_upload` presigned targets, reference inputs, and generated outputs (`urlWithoutWatermark` preferred by default unless `prefer_watermark_free: false`, falling back to `url`). Difflo enforces strict URL and dial-time validation across `internal/adapter/kling/media.go`, `internal/adapter/kling/upload.go`, `internal/app/media_persister.go`, and `internal/mcpclient/transport.go`:

- Every upload, reference, and result URL must use `https://` on a valid public ASCII DNS hostname (`ValidPublicMediaHost` and `ValidMediaURL`).
- Validation rejects IPv4 and IPv6 literals, single-label hosts, internal suffixes (`localhost`, `*.localhost`, `*.local`, `*.internal`), URL userinfo, custom ports, fragments, empty or `/` paths, and gateway-local `/v1/media/assets/...` paths.
- Media upload and download clients set `CheckRedirect` to `http.ErrUseLastResponse` (zero redirects) and never attach OAuth Bearer tokens. Presigned `file_upload` responses must also match the staged file's `data.fileSize` and `data.fileType`.
- `mcpclient.NewSafeMediaHTTPClient` and `mcpclient.NewSafeDialContext` resolve host IPs before connecting and block private, loopback, link-local, CGNAT (`100.64.0.0/10`), multicast, unspecified, documentation, benchmarking, NAT64, Teredo, 6to4, and reserved IPv4 and IPv6 prefixes (`mcpclient.IsBlockedDestinationIP`).
- When `providers.kling.bypass_proxy` is unset (`nil`), China media hosts (`klingai.com`, `kechuangai.com`, and validated suffixes in `providers.kling.extra_media_domains`) bypass system proxies for `cn`, while `global` media transfers follow environment proxy settings. Explicit `bypass_proxy: true` disables proxies across all regions.

## SQLite submit journal and pre-commit error classification

`SubmitJournal` (`internal/adapter/kling/journal.go`, table `kling_submit_journal`) and credit observations (`internal/adapter/kling/observation.go`, table `kling_credit_observations`) share the SQLite database with `engine_jobs` (`difflo.db`):

- Before sending any billable generation or `audio_edit` request, `SubmitJournal` claims an in-flight lock keyed by the SHA-256 digest of `(region, account, idempotency_key)` together with the `master.key`-derived identity binding digest (`BindingID`), `TaskTraceID`, and pre-submit credit balance observation.
- Process restarts and timeout recovery inspect `SubmitJournal` first and poll or reconcile exclusively on the original `(region, account)` matching `BindingID`.
- `classifySubmission` in `internal/adapter/kling/submission.go` releases the in-flight journal lock (`ReleaseRejected`) only when the upstream response has zero task IDs (`generationId`, `generation_id`, `taskId`, `task_id`), zero non-zero `creditsConsumed` or `credits_consumed` fields, no task `status` field, no malformed JSON, and matches one of five confirmed pre-commit rejection classes:
  1. `TASK.PointNotEnough` (or `point_not_enough` / `insufficient_credits`), returning `adapter.ErrCandidateIneligible` for cross-account failover.
  2. HTTP `401` or expired/invalid OAuth token errors, invalidating the account's 60s capability cache and failing over.
  3. HTTP `403` or membership, scope, model, or capability entitlement pre-check rejections, invalidating the account's 60s capability cache and failing over.
  4. HTTP `429` or pre-commit rate-limit rejections, placing the account into timed cooldown and failing over.
  5. JSON-RPC `-32602` or schema/parameter validation failures, releasing the journal and returning `invalid_parameter` (`adapter.ErrInvalidSpec`) immediately without retrying invalid arguments across other accounts.
- Network timeouts, connection resets, HTTP `5xx`, `"service is temporarily unavailable"` messages, malformed JSON, conflicting error codes, unknown errors, or any response containing a task ID or non-zero `creditsConsumed` remain locked on the original account (`MarkSubmitted` when a single valid task ID is present, or `MarkUncertain` surfacing `submit_uncertain` with `retryable=false`).
- Per-job credit attribution (`engine_jobs.accounting_json`) records `official` when the receipt includes `creditsConsumed`, `estimated` when a single non-overlapping task ran for that Kling identity between pre-submit and post-completion balance checks, or `pending_review` with an explicit reason code.

## Dynamic account catalog, 60s capability cache, and `/console` integration

- **Encrypted dynamic account catalog (`kling_accounts.enc`)**: Kling accounts managed through `/console` persist encrypted with AES-256-GCM in `<data_dir>/kling_accounts.enc` (`kling/console/catalog_v1`). At startup, `initKlingCatalog` merges `kling_accounts.enc` with `difflo.json` (`config.json`) without rewriting it. `Runtime.KlingConsole` (`KlingConsoleService`) hot-reloads account additions, updates, enable/disable toggles, deletions, and quota refreshes without server restart while blocking destructive edits or deletions on accounts with active concurrency slots or in-flight submissions.
- **60s in-memory capability cache**: `capabilityCache` (`internal/adapter/kling/cache.go`) caches `tools/list` by `(account, binding, region, resource)` and `who_am_i` by `(account, binding, region, resource, sorted_tools)` for 60 seconds (with injectable clock for tests). Entries invalidate on explicit account refresh, OAuth re-login, token refresh, identity/resource change, or upstream `401`, `403`, or tool-unavailable errors.
- **`/console` HTTP endpoints**: Protected by gateway Bearer `api_token` when configured:
  - Account management: `GET|POST /console/api/kling/accounts`, `PATCH|PUT|DELETE /console/api/kling/accounts/{account_id}`, and `POST /console/api/kling/accounts/{account_id}/enable`, `/disable`, `/refresh`.
  - Web-triggered OAuth login (loopback callback listener plus manual callback URL paste fallback with authorization-code and PKCE redaction): `POST /console/api/kling/accounts/{account_id}/oauth/start`, `GET .../oauth/status`, `POST .../oauth/callback`, `POST .../oauth/cancel`.
  - Test Generation (account-pinned image, video, 4.5 Preview draft finalization, and audio): `GET /console/api/kling/test-models`, `POST /console/api/kling/test-generate`, `GET /console/api/kling/test-jobs`, `GET /console/api/kling/test-jobs/{job_id}`, `POST /console/api/kling/test-jobs/{job_id}/finalize`.
  - Unified SQLite request logs: `GET /console/api/request-logs` returns up to the latest 1000 sanitized entries across Flow and Kling.
