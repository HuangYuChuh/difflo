<div align="center">
  <img src=".github/assets/difflo-banner.gif" alt="Difflo — AI Image & Video Smart Routing Gateway" width="100%" />
</div>

<div align="center">

# Difflo

**One flow for every image and video model.**

[English](README.md) | [简体中文](README.zh-CN.md) | [日本語](README.ja.md) | [繁體中文](README.zh-TW.md) | [한국어](README.ko.md) | [Español](README.es.md)

[![Latest release](https://img.shields.io/github/v/release/HuangYuChuh/difflo?color=blue)](https://github.com/HuangYuChuh/difflo/releases/latest)
[![Go 1.26+](https://img.shields.io/badge/Go-00ADD8.svg?logo=go&logoColor=white)](go.mod)
[![MCP Server](https://img.shields.io/badge/MCP-Model_Context_Protocol-purple.svg?logo=plug&label=MCP)](internal/mcp/)
[![Pure-Go SQLite](https://img.shields.io/badge/SQLite-003B57?style=flat&logo=sqlite&logoColor=white)](internal/ledger/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

</div>

**Difflo** is an open-source, self-hosted AI image, video, and audio generation gateway that pools official creative subscriptions, a built-in Google Flow session pool, and pay-as-you-go APIs behind a unified asynchronous REST API, OpenAI-compatible image endpoint, local multi-provider `/console`, and Model Context Protocol (MCP) server. Built in Go as a zero-CGO single binary, it prevents double credit deductions with a two-phase job state machine and schedules expiring credits with deterministic smart routing.

## Quick Start

### Option 1 · Download a prebuilt binary

Download the archive for your platform from [GitHub Releases](https://github.com/HuangYuChuh/difflo/releases/latest). Choose `darwin/arm64` or `darwin/amd64` for macOS, `windows/amd64` for Windows, or `linux/amd64` or `linux/arm64` for Linux. Verify it with `SHA256SUMS.txt`, extract it and run the following commands on a fresh installation.

```bash
./difflo init
./difflo doctor
./difflo serve
```

`difflo init` bootstraps `~/.difflo/difflo.json` and a `0600` AES-256 `master.key` automatically (and auto-discovers `~/.difflo/difflo.json` on subsequent runs).

For upgrades, stop Difflo and back up your data directory (including `master.key`, `vault.enc`, `flow_accounts.enc`, and `kling_accounts.enc`) along with any SQLite database (`difflo.db`) before replacing the executable. Keep your existing `difflo.json`. To add Google Flow or Kling to an older configuration, copy `providers.flow` or `providers.kling` from `difflo.example.json` (example accounts start disabled by default), or manage Flow and Kling accounts directly in `/console`.

### Option 2 · Build from source

Requires **Go 1.26.3+** (zero CGO or external runtime dependencies):

```bash
git clone https://github.com/HuangYuChuh/difflo.git
cd difflo
go build -o difflo ./cmd/difflo
./difflo version
```

Start the unified HTTP gateway (`REST` + `SSE` + `OpenAI` + `Streamable HTTP MCP`) with persistent SQLite WAL storage (for both credit ledger and crash-safe job state):

```bash
./difflo serve --addr 127.0.0.1:3426 --db ./difflo.db
```

Verify the gateway health check in another terminal:

```bash
curl -s 127.0.0.1:3426/healthz
```

Or run Difflo directly as a local `stdio` MCP server for coding and design agents (Claude Desktop, Cursor, Windsurf, or custom MCP hosts):

```bash
./difflo mcp --db ./difflo.db
```

## Core Features

- **Pooled Upstream Channels & Dual-Region Kling**: Connects **Dreamina** via its official `dreamina` CLI (`official_cli`), **LibTV** and [**Kling**](docs/fixtures/kling/README.md) via official Remote MCP (`official_mcp`, OAuth 2.1 DCR + PKCE), [**Google Flow**](docs/fixtures/flow/README.md) via the built-in `web_session` pool, and **OpenAI-compatible pay-as-you-go APIs** (`official_api`). Kling supports both China (`https://klingai.com/mcp/plugin`, direct by default) and Global (`https://kling.ai/mcp/plugin`, proxy-aware by default) generation while preserving existing `/mcp` grants, with explicit OAuth generation consent, dial-time SSRF-guarded dynamic CDN downloads, pre-commit non-billing error classification (`TASK.PointNotEnough`, HTTP `401`, HTTP `429`, HTTP `403`/entitlement, JSON-RPC `-32602` fail-fast), encrypted `kling_accounts.enc` zero-restart hot-reload, and 60s `who_am_i`/`tools/list` caching.
- **Google Flow Session Pool (`provider: flow`, `channel: web_session`)**: Multi-account session pool with startup and 5-minute quota sync, subscription tier routing (`Free`, `Plus`, `Ult`, `Ultra`, with zero-credit `Ult`/`Ultra` image accounting), background cookie rotation with live status and redacted audit logs, a 4-provider captcha load-balancing and failover pool (`yescaptcha`, `capsolver`, `captcha.run`, `2captcha`) following each account's proxy, image generation (`n` / `extra.image_count`, up to 14 reference uploads, 2K/4K/8K upsampling), video generation (`omni-1.2-flash`, `omni-1.2-flash-extend`, `veo-3.1-lite`), `difflo auth flow-login`, and contract fixtures in [`docs/fixtures/flow/README.md`](docs/fixtures/flow/README.md).
- **Multi-Provider Local Web Console (`/console`)**: Browser console protected by Bearer auth for Flow and Kling account management (persisted in encrypted `flow_accounts.enc` and `kling_accounts.enc` without rewriting `difflo.json`), web-triggered Kling OAuth login with zero-restart hot-reload, a unified Test Generation page (image, video, Kling 4.5 Preview draft finalization, audio), read-only Flow captcha and cookie rotation status, and unified SQLite Request Logs (`/console/api/request-logs`).
- **Kling Extended Creation Tools**: Dedicated REST subroutes (`/v1/providers/kling/tools`, `/elements`, `/motions`, `/voices`, `/audio-edit`) and 9 matching MCP tools (`element_list`, `element_get`, `element_create`, `element_update`, `element_delete`, `motion_library_list`, `voice_list`, `voice_create`, `audio_edit`) gated dynamically by each account's live or cached `tools/list`.
- **Two-Phase Anti-Double-Deduction State Machine & SQLite Crash Recovery**: Separates retryable pre-flight validation and reference staging (`preparing`, zero upstream billing impact) from upstream task confirmation (`committed`, strictly pinned to `(provider, account_id)`). Job snapshots, `SubmitAttempted` flags, and `UpstreamReceipt` handles are persisted to SQLite (`engine_jobs`); on restart, `Engine.Recover` automatically reconciles in-flight jobs on their original account without double billing.
- **Credit-Aware Deterministic Smart Routing**: Pure, zero-I/O route planner (`internal/router`) ranks accounts across four decaying credit buckets (`daily_free`, `monthly_sub`, `relax_free`, `payg_cash`) with four built-in strategies:
  - `smart_burn` *(default)*: Drains expiring `daily_free` credits first, then `monthly_sub` ordered by burn-rate urgency (`remaining / hours_until_reset`), then zero-credit `relax_free` queues, and finally `payg_cash`.
  - `smart_value`: Prioritizes zero-cost `relax_free` off-peak queues and `daily_free` allowances for batch workloads before touching `monthly_sub` or `payg_cash`.
  - `smart_fast`: Optimizes turnaround speed using `(success_rate^2 * (60 / ewma_latency_sec)) / (1 + 0.25 * queue_depth)` across active buckets.
  - `order`: Enforces strict operator-defined account `priority` ordering with automatic failover.
- **Media Staging, Dry-Run Quoting & Local Persistence**: Content-addressed `internal/staging` store validates reference uploads via magic bytes (`POST /v1/media/assets`), serves persisted generated outputs (`GET /v1/media/assets/{asset_id}`) with background GC pruning, and provides capability/cost dry-run quotes (`POST /v1/media/quote`).
- **Unified REST, SSE, OpenAI & Dual-Mode MCP Surface**: Exposes async job orchestration (`POST /v1/media/jobs` + real-time SSE `/events`), a synchronous OpenAI-compatible image wrapper (`POST /v1/images/generations`), mandatory Bearer token auth for non-loopback listeners, and an anti-timeout MCP server over both `stdio` and Streamable HTTP (`POST /mcp`).
- **Shadow Credit Ledger & Concurrency Guards**: Built-in `MemoryLedger` and pure-Go WAL `SQLiteLedger` manage per-account concurrency slot locks, EWMA latency/health metrics, quota cooldown circuit breakers, live quota sync, and single-slot half-open recovery probes.
- **AES-256-GCM Encrypted Credential Vault & Unified Secret Redaction**: Encrypts credentials at rest (`MemoryVault` and atomic `0600` `FileVault` with random 12-byte GCM nonces and key-bound AAD), zeroes plaintext via `SecretString`, and funnels all log/error/HTTP/SSE/MCP sanitization through `vault.Redact`.

## Architecture & How It Works

```mermaid
flowchart LR
    subgraph Callers["Callers & AI Agents"]
        A1["Backend Apps & Scripts (REST / SSE)"]
        A2["OpenAI SDK Clients (/v1/images/generations)"]
        A3["MCP Agents (Stdio / Streamable HTTP)"]
        A4["Operators (/console Web UI)"]
    end

    subgraph Difflo["Difflo Single Binary (Go)"]
        GW["Unified Gateway, /console & Dual-Mode MCP"]
        RT["Deterministic Router (smart_burn / value / fast / order)"]
        ENG["Two-Phase Job Engine (preparing -> committed -> reconciling)"]
        LDG["Shadow Credit Ledger (Memory / Pure-Go SQLite WAL)"]
        VLT["Encrypted Vault (AES-256-GCM + Secret Redaction)"]
    end

    subgraph Channels["Upstream Channels"]
        C1["Official Remote MCP (OAuth 2.1: LibTV, Kling CN & Global)"]
        C2["Official CLI (Dreamina)"]
        C3["Pay-as-you-go Fallback APIs"]
        C4["Web Session Pool (Google Flow)"]
    end

    A1 --> GW
    A2 --> GW
    A3 --> GW
    A4 --> GW
    GW --> ENG
    ENG --> RT
    RT <--> LDG
    ENG <--> LDG
    ENG --> Channels
    VLT --> Channels
```

### Two-Phase Job Lifecycle

| Phase | Billing Impact | Failure & Timeout Behavior |
| :--- | :--- | :--- |
| `queued` | None | Job accepted and awaiting account/slot acquisition. |
| `preparing` | **Zero** | Pre-flight checks and reference staging; errors release the slot and failover to the next candidate account. |
| `committed` | **Pinned** | Upstream receipt/task ID issued; job locks onto `(provider, account_id)` and never resubmits to another account. |
| `running` | Pinned | Account-affine polling and real-time progress emission (`0–100`). |
| `reconciling` | Pinned | Triggered on network/CLI timeout after commit; queries upstream task history on the same account to prevent double billing. |
| `succeeded` / `failed` / `canceled` | Settled | Terminal state; concurrency slot released and shadow ledger credit consumption settled. |

## Installation & Usage

### Build & Verify from Source

```bash
# Run full unit and in-process integration test suite
go test -v ./...

# Build standalone binary
go build -o difflo ./cmd/difflo
```

### CLI Reference

All commands and flags implemented in [`cmd/difflo/main.go`](cmd/difflo/main.go):

| Command | Flags | Description |
| :--- | :--- | :--- |
| `difflo init` | `--data-dir <dir>`<br>`--force` | Initialize `difflo.json` and a `0600` AES-256 `master.key` under `~/.difflo` (or `--data-dir`). |
| `difflo serve` | `--addr 127.0.0.1:3426`<br>`--config <path>`<br>`--data-dir <dir>`<br>`--db <path>`<br>`--reclaim-interval 30s`<br>`--quota-sync-interval 5m` | Start the unified HTTP server (REST, SSE, OpenAI, `POST /mcp`, `/console`) with background lease reclaim, live quota sync, cookie rotation, and crash recovery. Binding a non-loopback `--addr` requires `api_token` or `DIFFLO_API_TOKEN`. |
| `difflo mcp` | `--config <path>`<br>`--data-dir <dir>`<br>`--db <path>` | Run the MCP JSON-RPC 2.0 server over `stdio` (`stdin`/`stdout`). |
| `difflo auth` | `set-key` / `list` / `delete` / `libtv-login` / `kling-login` / `flow-login` | Manage encrypted API keys (`--value-env` / `--stdin`), sign in to LibTV or Kling (CN & Global) via OAuth, and import or validate Google Flow session cookies. |
| `difflo doctor` | `--config <path>`<br>`--data-dir <dir>`<br>`--db <path>` | Inspect runtime readiness, loaded adapters, vault key source, and account count. |
| `difflo quota` | `--config <path>`<br>`--data-dir <dir>`<br>`--db <path>`<br>`--sync=true` | Sync live balances from supported providers and output a redacted account quota snapshot. |
| `difflo version` | *(none)* | Print the installed build version. |

### MCP Client Configuration (`stdio`)

Add Difflo to your MCP client configuration (e.g., `claude_desktop_config.json` or `.cursor/mcp.json`):

```json
{
  "mcpServers": {
    "difflo": {
      "command": "/ABSOLUTE/PATH/TO/difflo",
      "args": ["mcp", "--db", "/ABSOLUTE/PATH/TO/difflo.db"]
    }
  }
}
```

Or connect Streamable HTTP MCP clients directly to `127.0.0.1:3426/mcp` while `difflo serve` is running.

## API & MCP Overview

### HTTP Endpoints

Implemented in [`internal/gateway/`](internal/gateway/):

| Method & Path | Description |
| :--- | :--- |
| `GET /healthz` | Health and version check (`200 OK`, exempt from Bearer auth). |
| `POST /v1/media/assets` | Upload or register reference images/videos with magic-byte and size validation; returns `asset_id`. |
| `GET /v1/media/assets/{asset_id}` | Serve staged reference media or persisted generated outputs. |
| `POST /v1/media/quote` | Dry-run capability check and ranked candidate quote across eligible accounts without deducting credits. |
| `POST /v1/media/jobs` | Submit an async `image`, `video`, or `audio` job with an optional `Idempotency-Key`. Returns `202 Accepted`. |
| `POST /v1/media/jobs/{job_id}/finalize` | Confirm separate paid `1080p` Kling 4.5 Preview finalization with the local `480p` draft ID and `{"confirm":true}`. |
| `GET /v1/media/jobs/{job_id}` | Fetch normalized job phase, `0–100` progress, provider/account attribution, credit `accounting`, and `media_urls` (persisted across restarts). |
| `GET /v1/media/jobs/{job_id}/events` | Stream live `job.update` Server-Sent Events (`text/event-stream`) with `: keepalive` heartbeats. |
| `POST /v1/media/jobs/{job_id}/cancel` | Cancel an active job and release its account concurrency slot. |
| `POST /v1/images/generations` | OpenAI-compatible synchronous image generation (`size` auto-maps to normalized `aspect_ratio` and `resolution`). |
| `GET /v1/providers/kling/tools`<br>`GET, POST /v1/providers/kling/elements`<br>`GET, PATCH, PUT, DELETE /v1/providers/kling/elements/{element_id}`<br>`GET /v1/providers/kling/motions`<br>`GET, POST /v1/providers/kling/voices`<br>`POST /v1/providers/kling/audio-edit` | Kling extended creation subroutes gated per account by live or 60s-cached `tools/list` and OAuth scopes (`generation.read` / `generation.create`), with `SubmitJournal` anti-double-deduction on `audio-edit`. |
| `POST /mcp` | Streamable HTTP MCP endpoint supporting JSON-RPC 2.0 and SSE `notifications/progress`. |
| `GET /console`<br>`/console/api/flow/*`<br>`/console/api/kling/*`<br>`GET /console/api/request-logs` | Multi-provider local web console for Flow and Kling account management (`flow_accounts.enc` / `kling_accounts.enc`), web Kling OAuth hot-reload, unified Test Generation, read-only Flow captcha & cookie rotation status, and unified SQLite request logs. |

> When `api_token` (or `DIFFLO_API_TOKEN`) is configured, or whenever `--addr` binds a non-loopback address, all endpoints except `GET /healthz` require `Authorization: Bearer <token>`.

#### Example: Submit an Async Video Job

```bash
curl -X POST 127.0.0.1:3426/v1/media/jobs \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: shot-001-v1" \
  -d '{
    "kind": "video",
    "model": "kling-video-v3_0_turbo",
    "prompt": "Aerial tracking shot over neon-lit wet streets at dusk, 35mm cinema lens",
    "aspect_ratio": "16:9",
    "resolution": "1080p",
    "duration_sec": 5,
    "route_mode": "smart_burn",
    "allow_relax": true
  }'
```

#### Example: OpenAI-Compatible Synchronous Image Generation

```bash
curl -X POST 127.0.0.1:3426/v1/images/generations \
  -H "Content-Type: application/json" \
  -d '{
    "model": "auto",
    "prompt": "Minimalist isometric glass server rack glowing with cyan light",
    "size": "1024x1024",
    "route_mode": "smart_fast"
  }'
```

### MCP Tools (Anti-Timeout Design)

The [MCP tools](internal/mcp/) share the same job store, staging pipeline, and idempotency keys as REST.

| MCP Tool | Execution Model | Required Arguments | Purpose |
| :--- | :--- | :--- | :--- |
| `generate_image` | Blocking + `notifications/progress` | `prompt` | Generates images synchronously while streaming progress (`0–100`) to keep MCP client sessions alive. |
| `submit_video_job` | Async | `prompt`, `model` | Enqueues a video job and returns `job_id` immediately. Use `kling-video-v4_5_preview` with `resolution=480p` to request a draft. |
| `finalize_video_job` | Async | `job_id`, `confirm=true` | Confirms separate paid `1080p` `draft_to_final_video` finalization of an eligible `480p` draft on its original account. |
| `submit_audio_job` | Async | `prompt`, `model` | Submits an async audio mix (`kling-audio-v1_0` in `fast` or `pro` mode) on accounts entitled to `text_to_audio`. |
| `get_media_job` | Instant status lookup | `job_id` | Polls normalized phase, progress percentage, `media_urls`, credit `accounting`, and structured error details. |
| `element_list`, `element_get`, `motion_library_list`, `voice_list` | Synchronous read | `id` (`element_get`); optional `account_id`, `taskTraceId` | Queries Kling subject elements, motion library entries, and custom voices (requires `generation.read` and live/cached `tools/list` availability). |
| `element_create`, `element_update`, `element_delete`, `voice_create`, `audio_edit` | Synchronous / receipted mutation | `name` (`element_create`), `id` (`element_update` / `element_delete`); tool-specific fields | Manages Kling elements and custom voices or submits `audio_edit` with `SubmitJournal` anti-double-deduction (requires `generation.create` and `tools/list` availability). |

New Kling logins in China (`https://klingai.com/mcp/plugin`) and Global (`https://kling.ai/mcp/plugin`) use the regional `/mcp/plugin` endpoint while preserving existing `/mcp` grants on their original origin. Kling 4.5 Preview `480p` draft to `1080p` paid finalization and dual-region generation, upload, and SSRF-guarded CDN download are live-verified. Audio 1.0 (`text_to_audio`) and extended creation tools are dynamically gated per account via `tools/list` and `who_am_i`. See the [Kling contract guide](docs/fixtures/kling/README.md).

Kling jobs report [per-job credit usage](docs/fixtures/kling/README.md#逐笔积分核算状态) as `official`, `estimated`, or `pending_review` in `accounting.status`. Pending entries omit `amount`. After a gateway address change, query the original job again to obtain the current local media link.

## Documentation

- [Architecture Specification (`docs/architecture.md`)](docs/architecture.md): System topology, unified protocol contracts, two-phase state machine, shadow credit ledger, and provider adapter matrix.
- [Repository Guardrails (`AGENTS.md`)](AGENTS.md): Non-negotiable architectural rules (approved channels, zero double deduction, secret hygiene, pure deterministic routing).
- [Provider Contract Fixtures (`docs/fixtures/`)](docs/fixtures/): Sanitized protocol notes and fixtures for [Kling Official Remote MCP](docs/fixtures/kling/README.md), [Google Flow (`web_session`)](docs/fixtures/flow/README.md), [LibTV Official Remote MCP](docs/fixtures/libtv/README.md), and [Dreamina Official CLI](docs/fixtures/dreamina/README.md).
- [LLM Context Index (`llms.txt`)](llms.txt): Structured machine-readable overview for AI coding assistants and search engines.

## Contributing & License

### Contributing

Issues and Pull Requests are welcome! Before submitting changes, please review [`AGENTS.md`](AGENTS.md) and ensure:

1. **Official channels only**: No browser automation, cookie scraping, or reverse-engineered web private APIs.
2. **Zero double deduction**: Preserve the `preparing` vs. `committed`/`reconciling` boundary in all adapter and engine paths.
3. **Secret hygiene**: Never expose raw OAuth tokens, API keys, or credentials in logs, tests, or error payloads.
4. **Verification**: All tests pass via `go test -v ./...` and `internal/router` remains pure and deterministic.

### License

Released under the [MIT License](LICENSE).
