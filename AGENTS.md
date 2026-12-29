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
- `cmd/difflo/`: CLI entrypoint (`init`, `serve`, `mcp`, `auth`, `doctor`, `quota`, `version`).
- `internal/app/`: Runtime wiring (`Build`, `BuildFromConfig`, `Runtime`, `StartBackground`, `DoctorReport`, `QuotaReport`) and `EngineJobService` bridge between `internal/engine` and `internal/gateway`, plus end-to-end integration tests.
- `internal/config/`: JSON configuration loader, account resolution, and `master.key` / `DIFFLO_MASTER_KEY` resolution.
- `internal/domain/`: Core types for jobs, media assets, accounts, credit buckets, capabilities, and route modes.
- `internal/adapter/`: Official provider adapter interface (`Prepare`, `Submit`, `Poll`, `Reconcile`, `Quota`) and provider implementations (`dreamina/`, `kling/`, `libtv/`, `payg/`).
- `internal/staging/`: Content-addressed local/memory reference media store with magic-byte validation and size guards.
- `internal/router/`: Deterministic route planner (`smart_burn`, `smart_value`, `smart_fast`, `order`).
- `internal/ledger/`: Memory and pure-Go SQLite shadow credit ledger, concurrency slot locks, lease reclamation, EWMA health writeback, and cooldown tracking.
- `internal/vault/`: AES-256-GCM encrypted credential store and unified secret redaction.
- `internal/engine/`: Two-phase async job state machine (`Preparing` failover vs `Committed` account-affine poll & `Reconcile`).
- `internal/gateway/`: Asynchronous HTTP REST API (`/v1/media/assets`, `/v1/media/quote`, `/v1/media/jobs`, SSE), and OpenAI image compatibility endpoint.
- `internal/mcp/`: Dual-mode MCP server (stdio and Streamable HTTP) for `generate_image`, `submit_video_job`, `submit_audio_job`, `finalize_video_job`, and `get_media_job`.
- `internal/mcpclient/`: Shared Remote MCP transport, JSON-RPC and SSE decoding, session negotiation, OAuth discovery and encrypted token storage.
- `internal/adapter/kling/`: Regional Kling Remote MCP uses `/mcp/plugin` for new logins and preserves existing `/mcp` grants. Login is read-only by default. Confirm draft finalization separately on the original account. Verify audio tools and models before submission. Generation requires explicit OAuth consent and verified regional media hosts. Keep the SQLite submit journal with the engine database and use the original account for recovery. Contract samples live in `docs/fixtures/kling/`.
- `internal/e2e/`: Offline smoke tests and Kling SQLite recovery. The `klinglive` build tag enables verification of an existing Kling task without new generation. `DIFFLO_LIVE_DREAMINA=1` enables live Dreamina generation.
- `docs/`: Architecture specification, handoff guide, and sanitized official provider contract fixtures (`docs/fixtures/`).

## Local Verification
```sh
go test -v ./...
go build ./cmd/difflo
```
