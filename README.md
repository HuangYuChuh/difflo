<!--
  Social Preview / Theme-Aware Banner Slot:
  Once light/dark SVG banners are added under .github/assets/, uncomment below:
  <div align="center">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset=".github/assets/banner-dark.svg">
      <source media="(prefers-color-scheme: light)" srcset=".github/assets/banner-light.svg">
      <img alt="Difflo — AI Image & Video Smart Routing Gateway" src=".github/assets/banner-light.svg" width="100%">
    </picture>
  </div>
-->

<div align="center">

# Difflo

**One flow for every image and video model.**

[English](README.md) | [简体中文](README.zh-CN.md) | [日本語](README.ja.md) | [繁體中文](README.zh-TW.md) | [한국어](README.ko.md) | [Español](README.es.md)

[![Go 1.26+](https://img.shields.io/badge/Go-00ADD8.svg?logo=go&logoColor=white)](go.mod)
[![MCP Server](https://img.shields.io/badge/MCP-Model_Context_Protocol-purple.svg?logo=plug&label=MCP)](internal/mcp/)
[![Pure-Go SQLite](https://img.shields.io/badge/SQLite-003B57?style=flat&logo=sqlite&logoColor=white)](internal/ledger/)

</div>

**Difflo** is an open-source, self-hosted AI image and video generation gateway that pools official creative subscriptions and pay-as-you-go APIs behind a unified asynchronous REST, OpenAI-compatible, and Model Context Protocol (MCP) interface for AI agents, creative studios, and internal media platforms. Built with Go as a zero-CGO single binary, it eliminates double credit deductions via a two-phase job state machine and maximizes subscription ROI with deterministic, credit-aware smart routing.

## Quick Start

Build the single binary from source (requires **Go 1.26.3+**, zero CGO or external runtime dependencies):

```bash
git clone https://github.com/HuangYuChuh/difflo.git
cd difflo
go build -o difflo ./cmd/difflo
./difflo version
```

Start the unified HTTP gateway (`REST` + `SSE` + `OpenAI` + `Streamable HTTP MCP`) with a persistent SQLite WAL credit ledger:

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

- **Official-Only Channel Pooling (Zero Web Scraping)**: Connects strictly through official Remote HTTP MCP servers (`OAuth 2.1` DCR + PKCE), official vendor CLI binaries running inside per-account isolated credential sandboxes, and official pay-as-you-go fallback APIs. Designed around official channels for **LibTV**, **Dreamina (即梦)**, **Kling (可灵)**, **Vidu**, and pay-as-you-go APIs—never browser automation or reverse-engineered private web endpoints.
- **Two-Phase Anti-Double-Deduction State Machine**: Separates retryable pre-flight validation and reference staging (`preparing`, zero upstream billing impact) from upstream task confirmation (`committed`, strictly pinned to `(provider, account_id)`). Network or CLI timeouts transition into account-affine `reconciling` rather than blind cross-account retries.
- **Credit-Aware Deterministic Smart Routing**: Pure, zero-I/O route planner (`internal/router`) ranks accounts across four decaying credit buckets (`daily_free`, `monthly_sub`, `relax_free`, `payg_cash`) with four built-in strategies:
  - `smart_burn` *(default)*: Drains expiring `daily_free` credits first, then `monthly_sub` ordered by burn-rate urgency (`remaining / hours_until_reset`), then zero-credit `relax_free` queues, and finally `payg_cash`.
  - `smart_value`: Prioritizes zero-cost `relax_free` off-peak queues and `daily_free` allowances for batch workloads before touching `monthly_sub` or `payg_cash`.
  - `smart_fast`: Optimizes turnaround speed using `(success_rate^2 * (60 / ewma_latency_sec)) / (1 + 0.25 * queue_depth)` across active buckets.
  - `order`: Enforces strict operator-defined account `priority` ordering with automatic failover.
- **Unified REST, SSE, OpenAI & Dual-Mode MCP Surface**: Exposes async job orchestration (`POST /v1/media/jobs` + real-time SSE `/events`), a synchronous OpenAI-compatible image wrapper (`POST /v1/images/generations`), and an anti-timeout MCP server over both `stdio` and Streamable HTTP (`POST /mcp`).
- **Shadow Credit Ledger & Concurrency Guards**: Built-in `MemoryLedger` and pure-Go WAL `SQLiteLedger` manage per-account concurrency slot locks, EWMA latency/health metrics, quota cooldown circuit breakers, and single-slot half-open recovery probes.
- **AES-256-GCM Encrypted Credential Vault & Secret Redaction**: Encrypts credentials at rest (`MemoryVault` and atomic `0600` `FileVault` with random 12-byte GCM nonces and key-bound AAD), zeroes plaintext via `SecretString`, and sanitizes tokens/keys out of logs, errors, and HTTP/SSE/MCP payloads.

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
        C2["Official CLI Sandboxes (Dreamina, Kling, Vidu)"]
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
| `difflo serve` | `--addr 127.0.0.1:3426`<br>`--db <path>` | Start the HTTP server exposing REST, SSE, OpenAI compatibility, and `POST /mcp`. Omit `--db` for an ephemeral in-memory ledger or pass a file path for persistent SQLite storage. |
| `difflo mcp` | `--db <path>` | Run the MCP JSON-RPC 2.0 server over `stdio` (`stdin`/`stdout`). |
| `difflo version` | *(none)* | Print the current Difflo build version (`difflo 0.1.0-dev`). |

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
| `GET /healthz` | Health and version check (`200 OK`). |
| `POST /v1/media/jobs` | Submit an async `image` or `video` job (`202 Accepted`). Supports `route_mode`, `allow_relax`, `reference_ids`, and `Idempotency-Key`. |
| `GET /v1/media/jobs/{job_id}` | Fetch normalized job phase, `0–100` progress, provider/account attribution, and `media_urls`. |
| `GET /v1/media/jobs/{job_id}/events` | Stream live `job.update` Server-Sent Events (`text/event-stream`) with `: keepalive` heartbeats. |
| `POST /v1/media/jobs/{job_id}/cancel` | Cancel an active job and release its account concurrency slot. |
| `POST /v1/images/generations` | OpenAI-compatible synchronous image generation (`size` auto-maps to normalized `aspect_ratio` and `resolution`). |
| `POST /mcp` | Streamable HTTP MCP endpoint supporting JSON-RPC 2.0 and SSE `notifications/progress`. |

#### Example: Submit an Async Video Job

```bash
curl -X POST 127.0.0.1:3426/v1/media/jobs \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: shot-001-v1" \
  -d '{
    "kind": "video",
    "model": "kling-v2",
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

Implemented in [`internal/mcp/tools.go`](internal/mcp/tools.go):

| MCP Tool | Execution Model | Required Arguments | Purpose |
| :--- | :--- | :--- | :--- |
| `generate_image` | Blocking + `notifications/progress` | `prompt` | Generates images synchronously while streaming progress (`0–100`) to keep MCP client sessions alive. |
| `submit_video_job` | Async immediate return | `prompt`, `model` | Enqueues 1–5 minute video jobs and returns `job_id` immediately so 60-second MCP tool timeouts never fire. |
| `get_media_job` | Instant status lookup | `job_id` | Polls normalized phase, progress percentage, `media_urls`, and structured retryable/non-retryable error details. |

## Documentation

- [Architecture Specification (`docs/architecture.md`)](docs/architecture.md) — System topology, unified protocol contracts, two-phase state machine, shadow credit ledger, and provider adapter matrix.
- [Repository Guardrails (`AGENTS.md`)](AGENTS.md) — Non-negotiable architectural rules (no web scraping, no double credit deduction, secret hygiene, pure deterministic routing).
- [Official Provider Contract Fixtures (`docs/fixtures/`)](docs/fixtures/) — Verified upstream integration notes for [LibTV Official Remote MCP](docs/fixtures/libtv/README.md) and [Dreamina Official CLI](docs/fixtures/dreamina/README.md).
- [LLM Context Index (`llms.txt`)](llms.txt) — Structured machine-readable overview for AI coding assistants and generative search engines.

## Contributing & License

### Contributing

Issues and Pull Requests are welcome! Before submitting changes, please review [`AGENTS.md`](AGENTS.md) and ensure:

1. **Official channels only**: No browser automation, cookie scraping, or reverse-engineered web private APIs.
2. **Zero double deduction**: Preserve the `preparing` vs. `committed`/`reconciling` boundary in all adapter and engine paths.
3. **Secret hygiene**: Never expose raw OAuth tokens, API keys, or credentials in logs, tests, or error payloads.
4. **Verification**: All tests pass via `go test -v ./...` and `internal/router` remains pure and deterministic.

### License

A formal open-source `LICENSE` file has not yet been published in this repository. Until an explicit license file is added by the maintainers, standard copyright rules apply; please open an issue if you would like to confirm licensing terms for production redistribution.
