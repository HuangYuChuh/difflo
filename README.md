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

**Difflo** is an open-source, self-hosted AI image, video and audio generation gateway that pools official creative subscriptions and pay-as-you-go APIs behind a unified asynchronous REST, OpenAI-compatible, and Model Context Protocol (MCP) interface for AI agents, creative studios, and internal media platforms. Built with Go as a zero-CGO single binary, it eliminates double credit deductions via a two-phase job state machine and maximizes subscription ROI with deterministic, credit-aware smart routing.

## Quick Start

### Option 1 · Download a prebuilt binary

Download the archive for your platform from [GitHub Releases](https://github.com/HuangYuChuh/difflo/releases/latest). Choose `darwin/arm64` or `darwin/amd64` for macOS, `windows/amd64` for Windows, or `linux/amd64` or `linux/arm64` for Linux. Verify it with `SHA256SUMS.txt`, extract it and run the following commands on a fresh installation.

```bash
./difflo init
./difflo doctor
./difflo serve
```

`difflo init` bootstraps `~/.difflo/difflo.json` and a `0600` AES-256 `master.key` automatically (and auto-discovers `~/.difflo/difflo.json` on subsequent runs).

For upgrades, stop Difflo and back up the data directory and any separate SQLite database. Replace the executable and keep your configuration. To add Kling, copy the `providers.kling` section from `difflo.example.json` and use the same account ID for sign-in and configuration. The example account is disabled by default.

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

- Difflo uses **official channels only**. It supports **Dreamina** through its CLI, **LibTV** and [**Kling**](docs/fixtures/kling/README.md) through Remote MCP, and **OpenAI-compatible paid APIs**. Kling generation requires explicit authorization in China. Global accounts support sign-in, balance checks and inspection of existing tasks. Global generation remains off pending regional media verification.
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
    end

    subgraph Difflo["Difflo Single Binary (Go)"]
        GW["Unified Gateway & Dual-Mode MCP"]
        RT["Deterministic Router (smart_burn / value / fast / order)"]
        ENG["Two-Phase Job Engine (preparing -> committed -> reconciling)"]
        LDG["Shadow Credit Ledger (Memory / Pure-Go SQLite WAL)"]
        VLT["Encrypted Vault (AES-256-GCM + Secret Redaction)"]
    end

    subgraph Channels["Official Upstream Channels"]
        C1["Official Remote MCP (OAuth 2.1: LibTV, Kling)"]
        C2["Official CLI (Dreamina)"]
        C3["Pay-as-you-go Fallback APIs"]
    end

    A1 --> GW
    A2 --> GW
    A3 --> GW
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
| `difflo serve` | `--addr 127.0.0.1:3426`<br>`--config <path>`<br>`--data-dir <dir>`<br>`--db <path>`<br>`--reclaim-interval 30s`<br>`--quota-sync-interval 5m` | Start the unified HTTP server (REST, SSE, OpenAI, `POST /mcp`) with background lease reclaim, live quota sync, and crash recovery. Binding a non-loopback `--addr` requires `api_token` or `DIFFLO_API_TOKEN`. |
| `difflo mcp` | `--config <path>`<br>`--data-dir <dir>`<br>`--db <path>` | Run the MCP JSON-RPC 2.0 server over `stdio` (`stdin`/`stdout`). |
| `difflo auth` | `set-key` / `list` / `delete` / `libtv-login` / `kling-login` | Manage encrypted API keys (`--value-env` / `--stdin`) and sign in to LibTV or Kling via OAuth. |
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

Implemented in [`internal/gateway/server.go`](internal/gateway/server.go) and [`internal/gateway/openai.go`](internal/gateway/openai.go):

| Method & Path | Description |
| :--- | :--- |
| `GET /healthz` | Health and version check (`200 OK`, exempt from Bearer auth). |
| `POST /v1/media/assets` | Upload or register reference images/videos with magic-byte and size validation; returns `asset_id`. |
| `GET /v1/media/assets/{asset_id}` | Serve staged reference media or persisted generated outputs. |
| `POST /v1/media/quote` | Dry-run capability check and ranked candidate quote across eligible accounts without deducting credits. |
| `POST /v1/media/jobs` | Submit an async `image`, `video` or `audio` job with an optional `Idempotency-Key`. Returns `202 Accepted`. |
| `POST /v1/media/jobs/{job_id}/finalize` | Approve a separate paid Kling finalization with the local draft ID and `{"confirm":true}`. |
| `GET /v1/media/jobs/{job_id}` | Fetch normalized job phase, `0–100` progress, provider/account attribution, and `media_urls` (persisted across restarts). |
| `GET /v1/media/jobs/{job_id}/events` | Stream live `job.update` Server-Sent Events (`text/event-stream`) with `: keepalive` heartbeats. |
| `POST /v1/media/jobs/{job_id}/cancel` | Cancel an active job and release its account concurrency slot. |
| `POST /v1/images/generations` | OpenAI-compatible synchronous image generation (`size` auto-maps to normalized `aspect_ratio` and `resolution`). |
| `POST /mcp` | Streamable HTTP MCP endpoint supporting JSON-RPC 2.0 and SSE `notifications/progress`. |

> When `api_token` (or `DIFFLO_API_TOKEN`) is configured—or whenever `--addr` binds a non-loopback address—all endpoints except `GET /healthz` require `Authorization: Bearer <token>`.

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

The [MCP tools](internal/mcp/) share the same jobs and idempotency keys as REST.

| MCP Tool | Execution Model | Required Arguments | Purpose |
| :--- | :--- | :--- | :--- |
| `generate_image` | Blocking + `notifications/progress` | `prompt` | Generates images synchronously while streaming progress (`0–100`) to keep MCP client sessions alive. |
| `submit_video_job` | Async | `prompt`, `model` | Returns a video job ID. Use `kling-video-v4_5_preview` and `resolution=480p` to request a draft. |
| `finalize_video_job` | Async | `job_id`, `confirm=true` | After reviewing one eligible draft, approve the separate charge on its original account. |
| `submit_audio_job` | Async | `prompt`, `model` | Request one mix from `kling-audio-v1_0` in `fast` (default) or `pro` mode. |
| `get_media_job` | Instant status lookup | `job_id` | Polls normalized phase, progress percentage, `media_urls`, and structured retryable/non-retryable error details. |

New Kling logins use the regional `/mcp/plugin` endpoint. Existing `/mcp` grants remain valid on their original endpoint. Difflo verifies the audio tool and model on the selected account before submission. Paid finalization and audio delivery still need live verification. See the [Kling guide](docs/fixtures/kling/README.md).

Kling jobs report [per-job credit usage](docs/fixtures/kling/README.md#逐笔积分核算状态) as `official`, `estimated` or `pending_review` in `accounting.status`. Pending entries omit `amount`. After a gateway address change, query the original job again to get the current local media link.

## Documentation

- [Architecture Specification (`docs/architecture.md`)](docs/architecture.md) — System topology, unified protocol contracts, two-phase state machine, shadow credit ledger, and provider adapter matrix.
- [Repository Guardrails (`AGENTS.md`)](AGENTS.md) — Non-negotiable architectural rules (no web scraping, no double credit deduction, secret hygiene, pure deterministic routing).
- [Official Provider Contract Fixtures (`docs/fixtures/`)](docs/fixtures/) — Integration notes for [Kling Official Remote MCP](docs/fixtures/kling/README.md), [LibTV Official Remote MCP](docs/fixtures/libtv/README.md) and [Dreamina Official CLI](docs/fixtures/dreamina/README.md).
- [LLM Context Index (`llms.txt`)](llms.txt) — Structured machine-readable overview for AI coding assistants and generative search engines.

## Contributing & License

### Contributing

Issues and Pull Requests are welcome! Before submitting changes, please review [`AGENTS.md`](AGENTS.md) and ensure:

1. **Official channels only**: No browser automation, cookie scraping, or reverse-engineered web private APIs.
2. **Zero double deduction**: Preserve the `preparing` vs. `committed`/`reconciling` boundary in all adapter and engine paths.
3. **Secret hygiene**: Never expose raw OAuth tokens, API keys, or credentials in logs, tests, or error payloads.
4. **Verification**: All tests pass via `go test -v ./...` and `internal/router` remains pure and deterministic.

### License

Released under the [MIT License](LICENSE).
