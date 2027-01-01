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
- `internal/adapter/`: Official provider adapter interface (`Prepare`, `Submit`, `Poll`, `Reconcile`, `Quota`) and provider implementations (`dreamina/`, `flow/`, `kling/`, `libtv/`, `payg/`).
- `internal/staging/`: Content-addressed local/memory reference media store with magic-byte validation and size guards.
- `internal/router/`: Deterministic route planner (`smart_burn`, `smart_value`, `smart_fast`, `order`).
- `internal/ledger/`: Memory and pure-Go SQLite shadow credit ledger, concurrency slot locks, lease reclamation, EWMA health writeback, and cooldown tracking.
- `internal/vault/`: AES-256-GCM encrypted credential store and unified secret redaction.
- `internal/engine/`: Two-phase async job state machine (`Preparing` failover vs `Committed` account-affine poll & `Reconcile`).
- `internal/gateway/`: Asynchronous HTTP REST API (`/v1/media/assets`, `/v1/media/quote`, `/v1/media/jobs`, SSE), OpenAI image compatibility endpoint, and multi-provider local web console (`/console` with Flow and Kling account management, web-triggered Kling OAuth login with zero-restart hot-reload, Test Generation for image/video/4.5 draft finalize/audio, and unified SQLite Request Logs via `/console/api/request-logs`).
- `internal/mcp/`: Dual-mode MCP server (stdio and Streamable HTTP) for `generate_image`, `submit_video_job`, `submit_audio_job`, `finalize_video_job`, and `get_media_job`.
- `internal/mcpclient/`: Shared Remote MCP transport, JSON-RPC and SSE decoding, session negotiation, OAuth discovery and encrypted token storage.
- `internal/adapter/kling/`: Regional Kling Remote MCP supports both `cn` (direct by default) and `global` (proxy-aware by default, honoring `bypass_proxy`) generation using `/mcp/plugin` on pinned regional HTTPS origins (`klingai.com` for `cn` and `kling.ai` for `global`) while preserving existing `/mcp` grants. Login is read-only by default. Confirm draft finalization separately on the original account. Verify audio tools and models before submission. Generation requires explicit OAuth consent. Upload, reference, and result media URLs from official MCP responses must use HTTPS on valid public DNS hostnames without userinfo, custom ports, fragments, redirects, or `/v1/media/assets/...` paths, and `mcpclient.NewSafeMediaHTTPClient` blocks private, loopback, link-local, CGNAT, multicast, and reserved IPs at dial time (`klingai.com`, `kechuangai.com`, and configured `extra_media_domains` bypass proxy for `cn` when `bypass_proxy` is unset). Keep the SQLite submit journal with the engine database and use the original account for recovery. Only confirmed pre-commit rejections without a task ID or charge (`TASK.PointNotEnough`, HTTP `401`, HTTP `429` cooldown, JSON-RPC `-32602` or invalid parameters fail-fast, and HTTP `403` or entitlement pre-checks) release the submit journal. Timeouts, disconnects, HTTP `5xx`, unknown errors, or any response with a task ID or non-zero `creditsConsumed` stay locked on the original account. Dynamic accounts persist encrypted in `kling_accounts.enc` (merged with `config.json` without rewriting it) and hot-reload without restart via `Runtime.KlingConsole`. `who_am_i` and `tools/list` use a 60s in-memory cache scoped by `(account, binding, region, resource)` (+ sorted tool filter for `who_am_i`). Contract samples live in `docs/fixtures/kling/`.
- `internal/adapter/flow/`: Built-in Google Flow (`provider: flow`, `channel: web_session`) multi-account pool with startup and 5-minute quota sync, tier routing (`Free` / `Plus` / `Ult` / `Ultra`), background cookie rotation, four global captcha providers (`yescaptcha`, `capsolver`, `captcha.run`, `2captcha`) following each account's proxy, image (`n` / `extra.image_count`, up to 14 reference images) and video (`omni-1.2-flash`, `omni-1.2-flash-extend`, `veo-3.1-lite`) generation, SQLite submit journal (`flow_submit_journal`), CLI management (`difflo auth flow-login`, `difflo quota`, `difflo doctor`), and local web console (`/console` reusing Bearer auth, account management & batch import/export, test generation page, and latest 1000 request logs). Contract samples live in `docs/fixtures/flow/`.
- `internal/e2e/`: Offline smoke tests and Kling SQLite recovery. The `klinglive` build tag enables verification of an existing Kling task without new generation. `DIFFLO_LIVE_DREAMINA=1` enables live Dreamina generation. `DIFFLO_LIVE_FLOW=1` enables live Flow image and video verification.
- `docs/`: Architecture specification, handoff guide, and sanitized provider contract fixtures (`docs/fixtures/`).

## Local Verification
```sh
go test -v ./...
go build ./cmd/difflo
```
