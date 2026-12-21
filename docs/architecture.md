# Difflo Architecture Specification

## 1. Positioning & Design Boundaries

Difflo is a local-first and self-hosted AI media gateway written in Go. It pools multiple official AI image and video creation subscriptions together with pay-as-you-go APIs behind one unified HTTP REST API and MCP Server.

### Hard Boundaries
- **Official channels only**: Subscription adapters talk exclusively to official Remote MCP servers (OAuth 2.1) or official vendor CLI tools run inside isolated per-account credential sandboxes. Browser scraping and reverse-engineered private web APIs are explicitly out of scope.
- **Local-first & private team deployment**: Designed for individual creators, studios, and internal platforms (such as MuseFlow) bringing their own accounts (BYO-Account).
- **Single binary**: Zero mandatory external infrastructure in local mode (embedded SQLite + local filesystem staging); optional PostgreSQL/S3 backends for multi-node team deployments.

---

## 2. System Topology

```mermaid
flowchart TB
    subgraph Clients["Callers"]
        C1["MuseFlow Backend"]
        C2["Coding & Design Agents (MCP)"]
        C3["CLI / Scripts (REST)"]
    end

    subgraph Difflo["Difflo Single Binary (127.0.0.1:3426)"]
        HTTP["REST API (/v1/media/jobs, /v1/images/generations)"]
        MCP["Dual-Mode MCP Server (stdio / Streamable HTTP)"]
        Stage["Media Staging Pipeline (Upload / Validate / Persist)"]
        Router["Deterministic Router (smart_burn / smart_value / smart_fast)"]
        SM["Two-Phase Async Job State Machine"]
        Ledger["Shadow Credit Ledger & Slot Locks"]
        Vault["Encrypted Credential Vault (AES-256-GCM / Keychain)"]
    end

    subgraph Adapters["Official Provider Adapters"]
        P1["LibTV (Official Remote MCP, OAuth 2.1)"]
        P2["Dreamina / 即梦 (Official dreamina CLI Sandbox)"]
        P3["Kling / 可灵 (Official Remote MCP)"]
        P4["Vidu (Official vidu-cli, nopeak Queue)"]
        P5["Pay-as-you-go Fallback (KaienAPI / Volcengine Ark / Official API)"]
    end

    C1 --> HTTP
    C3 --> HTTP
    C2 --> MCP
    HTTP --> Stage
    MCP --> Stage
    Stage --> Router
    Router <--> Ledger
    Router --> SM
    SM --> Adapters
    Vault --> Adapters
```

---

## 3. Unified Protocol Contracts

### 3.1 Asynchronous REST API (Primary)
- `POST /v1/media/assets`: Upload or register reference images/videos, validate format/resolution, return a normalized `asset_id`.
- `POST /v1/media/quote`: Dry-run capability check and estimated credit/cash cost across eligible accounts.
- `POST /v1/media/jobs`: Create an async image or video generation job. Returns `202 Accepted` with `job_id`, selected `provider`, `account_id`, and `phase`.
- `GET /v1/media/jobs/{job_id}`: Query normalized job state (`queued`, `preparing`, `committed`, `running`, `succeeded`, `failed`, `canceled`), progress percentage, and persisted local/object-storage media URLs.
- `GET /v1/media/jobs/{job_id}/events`: SSE stream for real-time progress updates.
- `POST /v1/media/jobs/{job_id}/cancel`: Best-effort upstream cancellation and slot release.

Difflo stores new local outputs as `/v1/media/assets/{asset_id}` paths. REST, SSE and MCP resolve these paths and legacy loopback links when reading a job. Both `media_urls` and `assets[].url` use the configured `public_base_url` (including its path prefix) or the active HTTP listener. Standalone stdio returns relative paths when no public base is configured.

After changing the listening port, query the job again to obtain a fresh link. Existing records stay unchanged. Links to other hosts, URLs with query strings or fragments, and historical URLs with custom path prefixes remain intact.

### 3.2 Synchronous Compatibility Endpoint
- `POST /v1/images/generations`: OpenAI-compatible synchronous wrapper for fast image models (internally submits an async job and awaits completion up to request timeout).

### 3.3 Dual-Mode MCP Server (Anti-Timeout)
- **Images (`generate_image`)**: Blocks until completion while emitting MCP progress notifications to keep client connections alive.
- **Videos (`submit_video_job` + `get_media_job`)**: Explicitly split into submit and poll tools so 1–5 minute video generations never trip standard 60-second MCP tool timeouts.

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

For providers exposing real-time balance APIs (Kling, Vidu, Dreamina), the ledger periodically reconciles against upstream truth. For providers without a balance query endpoint (LibTV official MCP), the ledger tracks optimistic local deductions combined with `daily_soft_limit` and upstream insufficient-credit error circuit breaking.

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

## 6. Official Provider Adapter Contract

Every upstream channel implements a uniform `ProviderAdapter` interface:
- `Capabilities() CapabilitySet`
- `Prepare(ctx, account, job) (PreparedPayload, error)` (retryable)
- `Submit(ctx, account, prepared) (UpstreamReceipt, error)` (transitions to committed)
- `Poll(ctx, account, receipt) (UpstreamStatus, error)` (account-affine)
- `Reconcile(ctx, account, jobID) (UpstreamStatus, error)` (timeout recovery)
- `Quota(ctx, account) (QuotaSnapshot, error)` (optional; returns `ErrQuotaUnsupported` when black-box)

### Initial Official Provider Matrix
| Priority | Platform | Official Channel | Multi-Account Isolation |
| :--- | :--- | :--- | :--- |
| P0 | **LibTV** | Remote HTTP MCP (OAuth 2.1 DCR+PKCE) | Per-account encrypted OAuth token bundle |
| P0 | **Dreamina / 即梦** | Official `dreamina` CLI | Per-account isolated `HOME` / `XDG_CONFIG_HOME` sandbox |
| P0 | **Kling / 可灵** | [Official Remote MCP](fixtures/kling/README.md) | Encrypted OAuth credentials per region and account, SQLite submission journal |
| P1 | **Vidu** | Official open-source `vidu-cli` | Per-account `VIDU_TOKEN` + native `nopeak` queue |
| P0 Fallback | **Pay-as-you-go APIs** | KaienAPI / Volcengine Ark / Official HTTP API | API key pool with rate limits |

---

## 7. MuseFlow Integration Contract

MuseFlow's `backend/core-api/app/integration/routing/executor.py` will treat Difflo as a single HTTP sidecar/upstream:
1. MuseFlow submits normalized generation units to `POST http://<difflo-host>:3426/v1/media/jobs` with `route_mode` (`smart_burn` / `smart_value` / `smart_fast`) and `idempotency_key`.
2. Difflo handles multi-account subscription pooling, official CLI/MCP invocation, credit burn scheduling, and pay-as-you-go fallback.
3. Difflo persists generated media and returns stable download URLs/paths plus billing attribution (`provider`, `account_alias`, `bucket_type`, `estimated_cost`) back to MuseFlow.
