# Difflo Repository Rules

## Mission
Difflo is a single-binary Go gateway for AI image, video and audio creation models. It pools official subscription channels (Remote MCP / official CLI) and pay-as-you-go APIs behind a unified asynchronous REST and MCP interface.

## Non-Negotiable Constraints
1. **No web reverse engineering**: Never add browser automation, cookie scrapers, or unofficial web private-API hacks to core adapters. All subscription adapters must use official Remote MCP endpoints or official CLI binaries with per-account isolated home/config directories.
2. **No double deduction**: Once an adapter transitions a job from `prepare` to `committed` with an upstream job ID, the gateway must never blindly resubmit to another account on network timeout; it must poll or reconcile on the original account.
3. **Secret hygiene**: Encrypt all stored tokens and credentials at rest. Never log raw OAuth tokens, refresh tokens, cookies, or API keys in stdout, logs, error messages, or API responses.
4. **Fail loudly**: Do not swallow errors or return fabricated placeholder media. Surface structured domain errors at system boundaries.
5. **Pure routing core**: Keep `internal/router` deterministic and free of network/database I/O so every routing policy is exhaustively covered by fast unit tests.

## Directory Layout
- `cmd/difflo/`: CLI (`main.go`: `init`, `serve`, `mcp`, `auth`, `doctor`, `quota`, `version`).
- `internal/app/`: Wiring (`runtime.go`: `Build`, `Runtime`; `service.go`: `EngineJobService`).
- `internal/config/`: Config, accounts, and `master.key` loader (`config.go`).
- `internal/domain/`: Job, asset, account, bucket, tier, and route types (`types.go`).
- `internal/adapter/`: `ProviderAdapter` (`adapter.go`), `dreamina/` (`docs/fixtures/dreamina/README.md`), `libtv/` (`docs/fixtures/libtv/README.md`), `payg/`.
- `internal/adapter/kling/`: Kling Remote MCP (`provider.go`). For Kling MCP, extended tools, or Kling OAuth, read `docs/kling-adapter.md` and `docs/fixtures/kling/README.md`.
- `internal/adapter/flow/`: Flow `web_session` pool (`adapter.go`). For Flow sessions, rotation, captcha, or Flow console, read `docs/flow-adapter.md`, `docs/flow-image-benchmark.md`, and `docs/fixtures/flow/README.md`.
- `internal/staging/`: Media store and magic-byte guards (`store.go`).
- `internal/router/`: Pure planner (`planner.go`: `smart_burn`, `smart_value`, `smart_fast`, `order`).
- `internal/ledger/`: Memory/SQLite ledger, slots, and cooldowns (`ledger.go`, `sqlite.go`).
- `internal/vault/`: AES-256-GCM vault and redaction (`vault.go`, `redact.go`).
- `internal/engine/`: Two-phase engine (`engine.go`). For state transitions, billing, or API/MCP/console contracts, read `docs/architecture.md`.
- `internal/gateway/`: REST API (`/v1/media/*`, `/v1/providers/kling/*`) and `/console` (`server.go`).
- `internal/mcp/`: Dual-mode MCP server (stdio and `/mcp`, `server.go`).
- `internal/mcpclient/`: Remote MCP, `NewSafeMediaHTTPClient`, and OAuth 2.1 (`client.go`).
- `internal/e2e/`: Integration tests (`harness_test.go`; `-tags klinglive`, `DIFFLO_LIVE_DREAMINA=1`, `DIFFLO_LIVE_FLOW=1`).
- `docs/`: System specs (`docs/architecture.md`, `docs/handoff.md`).

## Local Verification
```sh
go test -v ./...
go build ./cmd/difflo
```
