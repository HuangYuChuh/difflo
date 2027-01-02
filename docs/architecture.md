# Difflo Architecture Specification

## 1. Positioning & Design Boundaries

Difflo is a local-first and self-hosted AI media gateway written in Go. It pools official AI image, video, and audio creation channels alongside a built-in Google Flow `web_session` pool and pay-as-you-go APIs behind one unified HTTP REST API, local multi-provider web console, and dual-mode MCP Server.

### Hard Boundaries
- **Approved upstream channels only**: Subscription and session adapters talk strictly to official Remote MCP servers (OAuth 2.1), official vendor CLI tools run inside isolated per-account credential sandboxes, or Difflo's built-in encrypted `web_session` pool for Google Flow. Unapproved browser automation and third-party scrapers are out of scope.
- **Local-first & private team deployment**: Designed for individual creators, studios, and internal platforms (such as MuseFlow) bringing their own accounts (BYO-Account).
- **Single binary**: Zero mandatory external infrastructure in local mode (embedded pure-Go SQLite + local filesystem staging); optional PostgreSQL/S3 backends for multi-node team deployments.

---

## 2. System Topology

```mermaid
flowchart TB
    subgraph Clients["Callers"]
        C1["MuseFlow Backend"]
        C2["Coding & Design Agents (MCP)"]
        C3["CLI / Scripts (REST)"]
        C4["Operators (/console Web UI)"]
    end

    subgraph Difflo["Difflo Single Binary (127.0.0.1:3426)"]
        HTTP["REST API (/v1/media/*, /v1/images/generations, /v1/providers/kling/*)"]
        Console["Multi-Provider Web Console (/console)"]
        MCP["Dual-Mode MCP Server (stdio / Streamable HTTP)"]
        Stage["Media Staging Pipeline (Upload / Validate / Persist)"]
        Router["Deterministic Router (smart_burn / smart_value / smart_fast / order)"]
        SM["Two-Phase Async Job State Machine"]
        Ledger["Shadow Credit Ledger & Slot Locks"]
        Vault["Encrypted Credential Vault (AES-256-GCM)"]
    end

    subgraph Adapters["Provider Adapters"]
        P1["LibTV (Official Remote MCP, OAuth 2.1)"]
        P2["Dreamina / 即梦 (Official dreamina CLI Sandbox)"]
        P3["Kling / 可灵 (Official Remote MCP: CN & Global)"]
        P4["Google Flow (Built-in web_session Pool)"]
        P5["Vidu (Planned: Official vidu-cli)"]
        P6["Pay-as-you-go Fallback (OpenAI-Compatible HTTP API)"]
    end

    C1 --> HTTP
    C3 --> HTTP
    C4 --> Console
    C2 --> MCP
    HTTP --> Stage
    Console --> Stage
    MCP --> Stage
    Stage --> Router
    Router <--> Ledger
    Router --> SM
    SM --> Adapters
    Vault --> Adapters
```

---

## 3. Unified Protocol Contracts

### 3.1 Asynchronous REST API & Provider Subroutes (Primary)
- `POST /v1/media/assets`: Upload or register reference images/videos, validate magic bytes and size, and return a normalized `asset_id`.
- `GET /v1/media/assets/{asset_id}`: Serve staged reference assets or persisted generated media outputs.
- `POST /v1/media/quote`: Dry-run capability check and estimated credit/cash cost across eligible accounts.
- `POST /v1/media/jobs`: Create an async `image`, `video`, or `audio` generation job. Returns `202 Accepted` with `job_id`, selected `provider`, `account_id`, and `phase`.
- `POST /v1/media/jobs/{job_id}/finalize`: Confirm separate paid `1080p` finalization (`{"confirm":true}`) for an eligible completed Kling 4.5 Preview `480p` draft on its original account.
- `GET /v1/media/jobs/{job_id}`: Query normalized job state (`queued`, `preparing`, `committed`, `running`, `reconciling`, `succeeded`, `failed`, `canceled`), progress percentage, credit `accounting`, and persisted local media URLs.
- `GET /v1/media/jobs/{job_id}/events`: SSE stream for real-time `job.update` progress events.
- `POST /v1/media/jobs/{job_id}/cancel`: Best-effort upstream cancellation and concurrency slot release.
- `GET /v1/providers/kling/tools`, `GET|POST /v1/providers/kling/elements`, `GET|PATCH|PUT|DELETE /v1/providers/kling/elements/{element_id}`, `GET /v1/providers/kling/motions`, `GET|POST /v1/providers/kling/voices`, `POST /v1/providers/kling/audio-edit`: Kling extended creation subroutes gated dynamically per account by live or 60s-cached `tools/list` and OAuth scopes (`generation.read` vs. `generation.create`), with `SubmitJournal` anti-double-deduction on `audio-edit`.
- `/console` (plus `/console/api/flow/*`, `/console/api/kling/*`, `/console/api/request-logs`): Multi-provider local web console protected by Bearer `api_token` when configured. Manages encrypted Flow (`flow_accounts.enc`) and Kling (`kling_accounts.enc`) accounts without rewriting `difflo.json`, runs web-triggered Kling OAuth login with zero-restart hot-reload, surfaces read-only Flow captcha pool and cookie rotation status, provides unified Test Generation (image, video, Kling 4.5 Preview draft finalization, audio), and queries unified SQLite request logs (latest 1000 entries).

Difflo stores new local outputs as `/v1/media/assets/{asset_id}` paths. REST, SSE and MCP resolve these paths and legacy loopback links when reading a job. Both `media_urls` and `assets[].url` use the configured `public_base_url` (including its path prefix) or the active HTTP listener. Standalone stdio returns relative paths when no public base is configured.

After changing the listening port, query the job again to obtain a fresh link. Existing records stay unchanged. Links to other hosts, URLs with query strings or fragments, and historical URLs with custom path prefixes remain intact.

### 3.2 Synchronous Compatibility Endpoint
- `POST /v1/images/generations`: OpenAI-compatible synchronous wrapper for fast image models (internally submits an async job and awaits completion up to request timeout).

### 3.3 Dual-Mode MCP Server (Anti-Timeout)
- **Images (`generate_image`)**: Blocks until completion while emitting MCP `notifications/progress` events (`0–100`) to keep client connections alive.
- **Videos (`submit_video_job` + `finalize_video_job` + `get_media_job`)**: Splits video submission and status polling so 1–5 minute generations never trip standard 60-second MCP tool timeouts, and requires explicit `confirm=true` on `finalize_video_job` before upgrading a `480p` Kling 4.5 Preview draft to `1080p`.
- **Audio (`submit_audio_job` + `get_media_job`)**: Submits async audio jobs (such as Kling Audio 1.0 `text_to_audio` in `fast` or `pro` mode) after checking account tool and model entitlements.
- **Extended Kling Tools (`element_list`, `element_get`, `element_create`, `element_update`, `element_delete`, `motion_library_list`, `voice_list`, `voice_create`, `audio_edit`)**: Exposed over both `stdio` and Streamable HTTP `/mcp` when `KlingToolsService` is wired, gated per account by live or 60s-cached `tools/list`.

---

## 4. Two-Phase Async Job State Machine

Media generations consume discrete credits per invocation. Blindly retrying a timed-out HTTP/CLI call on another account causes double billing. Difflo enforces a strict two-phase boundary:

```mermaid
stateDiagram-v2
    [*] --> Queued
    Queued --> Preparing: Acquire Account & Slot
    Preparing --> Queued: Upload/Validation Error (Release Slot, Switch Account)
    Preparing --> Committed: Upstream Job ID Confirmed
    Committed --> Running: Upstream Accepted
    Running --> Running: Affinity Poll on Same Account
    Committed --> Reconciling: Network/CLI Timeout (Never Resubmit)
    Running --> Reconciling: Poll Timeout
    Reconciling --> Running: Poll original receipt
    Reconciling --> Reconciling: Await original login or media download
    Reconciling --> Succeeded: Found Completed Output
    Reconciling --> Failed: Confirmed Terminal Error
    Running --> Succeeded: Media Downloaded & Persisted
    Running --> Failed: Upstream Rejection (Settle Ledger)
    Succeeded --> [*]
    Failed --> [*]
```

- **Phase 1 (`Preparing`)**: Parameter validation, reference asset staging to provider workspace, and pre-flight checks. Failures here have zero upstream billing impact and trigger automatic failover to the next candidate account or pay-as-you-go fallback.
- **Phase 2 (`Committed`)**: Once an upstream task ID (or deterministic client idempotency key) is issued, the job is pinned to `(provider, account_id)`. Timeouts enter `Reconciling` to inspect the upstream task list on that same account—never re-submitting to another account.

---

### 4.1 Execution and Recovery

Only one local executor can advance jobs in a file-backed SQLite database. The lock follows the database path reported by SQLite and lasts until all job runners have stopped. The `doctor` and `quota` commands never acquire it. Explicit quota updates require a matching account identity and mutation epoch.

Kling stores the original region, account, keyed identity digest, trace ID, generation ID and any confirmed charge in its submit journal. Recovery reads that journal before contacting the provider. A queued video with a receipt uses the normal video polling window. Missing authorization and interrupted downloads leave a durable `reconciling` job. Resuming the job queries the original receipt and settles the original reservation idempotently.

## 5. Shadow Credit Ledger & Smart Routing

### 5.1 Multi-Bucket Credit Model
Each account maintains one or more credit buckets:
1. **`daily_free`**: Resets every 24h (highest decay urgency).
2. **`monthly_sub`**: Resets on billing cycle date (scored by `remaining_credits / hours_until_reset`).
3. **`relax_free`**: Zero-credit off-peak / slow queue (e.g., Vidu `nopeak`).
4. **`payg_cash`**: Pay-as-you-go API balance (fallback safety net).

For providers exposing real-time balance APIs (Kling, Google Flow, Dreamina, Vidu), the ledger periodically reconciles against upstream truth (and records zero-credit `Ult`/`Ultra` image generations on Google Flow without deducting credits). For providers without a balance query endpoint (LibTV official MCP), the ledger tracks optimistic local deductions combined with `daily_soft_limit` and upstream insufficient-credit error circuit breaking.

Only outstanding holds are refundable. An accepted job with an unknown cost stays separate from a confirmed zero charge. When quota changes before a receipt arrives, the ledger tracks the observed decrease across the reservations already active at that point. Each portion can offset at most one charge. The balance stays approximate until a subsequent quota check resolves concurrent spending.

### 5.2 Routing Modes
- **`smart_burn` (Default for subscriptions)**:
  1. Filter by `CapabilityMatrix` (media kind, aspect ratio, resolution, reference count, video duration).
  2. Filter out accounts in cooldown, disabled, or at `active_slots >= max_concurrency`.
  3. Rank candidates in priority tiers: `daily_free` -> `monthly_sub` (highest burn urgency `remaining / hours_to_reset`) -> `relax_free` (if caller allows slow queue) -> `payg_cash`.
- **`smart_value`**: Prioritizes `relax_free` and `daily_free` for background/batch jobs, then `monthly_sub`, then `payg_cash`.
- **`smart_fast`**: Ranks usable candidates by `reliability^2 * (60 / ewma_latency_sec) / (1 + queue_depth_penalty)` with half-open single-slot probing after cooldown.
- **`order`**: Strict operator-defined priority list with failover.

---

## 6. Provider Adapter Contract

Every upstream channel implements a uniform `ProviderAdapter` interface:
- `Capabilities() CapabilitySet`
- `Prepare(ctx, account, job) (PreparedPayload, error)` (retryable)
- `Submit(ctx, account, prepared) (UpstreamReceipt, error)` (transitions to committed)
- `Poll(ctx, account, receipt) (UpstreamStatus, error)` (account-affine)
- `Reconcile(ctx, account, jobID) (UpstreamStatus, error)` (timeout recovery)
- `Quota(ctx, account) (QuotaSnapshot, error)` (optional; returns `ErrQuotaUnsupported` when black-box)

### Provider Matrix
| Priority | Platform | Upstream Channel | Multi-Account Isolation |
| :--- | :--- | :--- | :--- |
| P0 | **LibTV** | Remote HTTP MCP (OAuth 2.1 DCR+PKCE) | Per-account encrypted OAuth token bundle |
| P0 | **Dreamina / 即梦** | Official `dreamina` CLI | Per-account isolated `HOME` / `XDG_CONFIG_HOME` sandbox |
| P0 | **Kling / 可灵** | [Official Remote MCP (CN & Global)](fixtures/kling/README.md) | Encrypted OAuth credentials per region and account, `kling_accounts.enc` hot-reload, SQLite `SubmitJournal` |
| P0 | **Google Flow** | [Built-in `web_session` channel](fixtures/flow/README.md) | Encrypted multi-account cookie pool (`flow_accounts.enc`), background rotation, SQLite `flow_submit_journal` |
| P1 | **Vidu** | Planned: official open-source `vidu-cli` | Per-account `VIDU_TOKEN` + native `nopeak` queue |
| P0 Fallback | **Pay-as-you-go APIs** | OpenAI-compatible HTTP API | API key pool with rate limits |

### Kling Official Remote MCP (`official_mcp`) Channel Details
- **Dual-region generation**: Supports both China (`https://klingai.com/mcp/plugin`, direct by default) and Global (`https://kling.ai/mcp/plugin`, proxy-aware by default, honoring `bypass_proxy`) generation while preserving existing `/mcp` grants on their original origin.
- **SSRF-guarded dynamic CDN downloads & uploads**: Upload, reference, and output media URLs returned by official MCP calls enforce strict HTTPS, valid public DNS hostnames, zero redirects, no OAuth bearer forwarding, and dial-time SSRF blocking of loopback, private, link-local, CGNAT, multicast, and reserved IP ranges via `mcpclient.NewSafeMediaHTTPClient`.
- **Pre-commit non-billing error classification**: Only confirmed pre-commit rejections without a task ID or charge (`TASK.PointNotEnough`, HTTP `401`, HTTP `429` cooldown, HTTP `403`/entitlement pre-checks, and JSON-RPC `-32602` invalid-parameter fail-fast) release `SubmitJournal`; timeouts, disconnects, HTTP `5xx`, or responses carrying a task ID or non-zero `creditsConsumed` lock onto the original account.
- **Dynamic accounts & 60s capability cache**: Dynamic accounts persist encrypted in `kling_accounts.enc` without rewriting `difflo.json` and hot-reload with zero restart via `Runtime.KlingConsole`. `who_am_i` and `tools/list` are cached in memory for 60 seconds per `(account, binding, region, resource)`.
- **Draft finalization, audio & extended tools**: Kling 4.5 Preview `480p` draft to `1080p` `draft_to_final_video` paid finalization and dual-region generation are live-verified. Audio 1.0 (`text_to_audio`) and the 9 extended creation tools (`element_list`, `element_get`, `element_create`, `element_update`, `element_delete`, `motion_library_list`, `voice_list`, `voice_create`, `audio_edit`, plus `/v1/providers/kling/*`) are gated dynamically per account via live or cached `tools/list`.

### Built-in Flow (`web_session`) Channel Details
- **Multi-account pool & quota sync**: Runs quota sync (`nzlxg`) on startup and every 5 minutes by default (`--quota-sync-interval 5m`).
- **Tier-aware routing & zero-credit accounting**: `Free` (1K/2K images, `veo-3.1-lite`, `omni-1.2-flash` 3s–10s), `Plus` (+ `omni-1.2-flash` 11s–15s), `Ult` (+ 4K images), `Ultra` (+ 8K images), with zero-credit `Ult`/`Ultra` image accounting. Ineligible accounts are skipped during `Prepare` without billing impact.
- **Cookie rotation & audit logs**: Background `SessionManager` renews cookies via `/RotateCookies` and `/projects` with exponential backoff, surfaces real-time rotation status and redacted audit logs in `/console`, and marks expired sessions for re-import via `difflo auth flow-login` or `/console`.
- **Multi-provider captcha pool**: Supports `yescaptcha`, `capsolver`, `captcha.run`, and `2captcha` (v2 and legacy v1) in a thread-safe `balanced` or `failover` pool (`providers.flow.captcha_pool` / `providers.flow.captcha`) with timed cooldowns, read-only `/console/api/flow/captcha-status`, and per-account proxy routing.
- **Media generation**: Supports image generation with `n` / `extra.image_count` (1–4), up to 14 reference uploads (`maseQ`/`ogiZ0b`/`as29s`), and 2K/4K/8K upsampling (`SPrCad`/`LcEY2c`), plus video generation across `omni-1.2-flash`, `omni-1.2-flash-extend`, and `veo-3.1-lite` (text, start frame, first/last frame, up to 3 references, extend).
- **Multi-Provider Local Web Console (`/console`)**: Reuses gateway Bearer auth and manages both Flow (`flow_accounts.enc`) and Kling (`kling_accounts.enc`) accounts without rewriting `difflo.json`, runs web-triggered Kling OAuth login with zero-restart hot-reload, exposes unified Test Generation (image, video, Kling 4.5 Preview draft finalization, audio), displays Flow captcha and cookie rotation status, and serves unified SQLite request logs (`/console/api/request-logs`, latest 1000 sanitized entries).
- **CLI & live verification**: Managed via `difflo auth flow-login`, `difflo quota`, and `difflo doctor`. Live end-to-end verification is gated by `DIFFLO_LIVE_FLOW=1` (see [`docs/fixtures/flow/README.md`](fixtures/flow/README.md)).

---

## 7. MuseFlow Integration Contract

MuseFlow's `backend/core-api/app/integration/routing/executor.py` will treat Difflo as a single HTTP sidecar/upstream:
1. MuseFlow submits normalized generation units to `POST http://<difflo-host>:3426/v1/media/jobs` with `route_mode` (`smart_burn` / `smart_value` / `smart_fast`) and `idempotency_key`.
2. Difflo handles multi-account subscription pooling, official CLI/MCP invocation, credit burn scheduling, and pay-as-you-go fallback.
3. Difflo persists generated media and returns stable download URLs/paths plus billing attribution (`provider`, `account_alias`, `bucket_type`, `estimated_cost`) back to MuseFlow.
