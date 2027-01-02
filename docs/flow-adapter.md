# Google Flow web_session adapter reference

This reference defines the operational rules for Difflo's built-in Google Flow adapter (`provider: flow`, `channel: web_session`) in `internal/adapter/flow/`, `internal/app/flow_console_store.go`, `internal/app/flow_console_rotation.go`, `internal/app/flow_dynamic_adapter.go`, and `internal/gateway/console*.go`.

Read `docs/flow-image-benchmark.md` for verified output pixel dimensions, multi-reference latency profiles, single-account soak throughput, and `N+1` pool sizing formulas. Read `docs/fixtures/flow/README.md` for sanitized RPC payload fixtures, RPC ID tables, and `DIFFLO_LIVE_FLOW=1` live verification flags. Read `docs/architecture.md` for the two-phase job state machine and shadow credit ledger.

## Channel and encrypted multi-account pool

Difflo pools Google Flow sessions through its built-in `web_session` channel (`provider: flow`, `channel: web_session`):

- Account session cookies are encrypted at rest with AES-256-GCM in `vault.enc` (`flow/session/<email>`), paired with dynamic account catalog metadata in `<data_dir>/flow_accounts.enc` (`flow/console/catalog_v1`).
- At startup, `initFlowConsole` merges `flow_accounts.enc` and standalone vault sessions with `difflo.json` (`config.json`) without rewriting it. Runtime mutations through `/console` hot-swap the active `flow.Adapter` and `SessionManager` targets without restarting `difflo serve`.
- Each account supports independent `proxy_url` (`http`, `https`, `socks5`, `socks5h`), `base_url`, `priority`, `max_concurrency`, `image_concurrency`, and `video_concurrency` settings, while honoring provider-level `providers.flow.bypass_proxy` and `providers.flow.cookie_rotate_interval`.
- All stored cookies, session headers, captcha keys, and proxy credentials pass through `vault.Redact` so raw secrets never appear in stdout, logs, errors, or console responses.

## Quota sync, tier routing, and zero-credit accounting

Difflo reconciles each Flow account's live credit balance, reset timestamp, and subscription tier through RPC `nzlxg` (`internal/adapter/flow/quota.go` and `internal/app/background.go`):

- Quota sync runs automatically at startup and every 5 minutes by default (`difflo serve --quota-sync-interval 5m`), and on demand via `difflo quota --sync=true`.
- Canonical Flow tiers (`internal/domain/flow_tier.go`) enforce model, duration, and resolution gates:
  - `Free`: 1K and 2K images (`gemini-3.1-flash-image*`), `veo-3.1-lite` (4s, 6s, 8s), and `omni-1.2-flash` (3s to 10s).
  - `Plus`: All `Free` capabilities plus `omni-1.2-flash` 11s to 15s video generation.
  - `Ult`: All `Plus` capabilities plus 4K image generation.
  - `Ultra`: All `Ult` capabilities plus 8K image generation.
- When a job requires a higher tier than an account's synced tier, `Adapter.Prepare` returns `adapter.ErrCandidateIneligible` with zero billing or health penalty so the engine fails over to the next eligible account (or fails fast with `insufficient_tier` when no enabled account qualifies).
- `Ult` and `Ultra` image generations consume `0` Flow credits (`zeroCreditCostForImage`). The shadow ledger reserves `0` and commits `0` for `Ult` and `Ultra` image jobs, keeping `Remaining == 0` accounts routable for free image generation while preserving positive credit balance checks for video jobs.

## Background cookie rotation and cooldown health

### Session rotation (`SessionManager`)

`SessionManager` (`internal/adapter/flow/manager.go` and `internal/adapter/flow/rotator.go`) maintains session freshness in the background:

- Renews cookies periodically via `/RotateCookies` (supporting both root `https://flow.google.com` and multi-account `https://flow.google.com/u/<n>` paths) and refreshes `/projects` bootstrap metadata (`bl`, `FdrFJe`, `SNlM0e`, `oPEP7c`) with exponential backoff on transient errors.
- Emits secret-redacted rotation audit logs and exposes per-account rotation state, last-rotated timestamps, and sanitized error hints to `/console`.
- Marks unrecoverable or signed-out sessions as expired so operators know to re-import fresh cookies via `difflo auth flow-login` or `/console` (recommended from an incognito browser window closed after export so interactive tabs do not invalidate the server's rotation chain). Importing newer cookies clears the expired state automatically.

### Throttle cooldown and consecutive failure protection

- Upstream sliding-window rate limits (`PUBLIC_ERROR_USER_REQUESTS_THROTTLED`) and exhausted `PUBLIC_ERROR_UNUSUAL_ACTIVITY` captcha retry loops place the Flow account into a timed cooldown (`status: cooldown`, `enabled: true`) without incrementing permanent auto-disable failure counters.
- When a timed cooldown expires, the SQLite/memory ledger enforces atomic single-probe recovery (`RequiresProbe` with `ActiveSlots == 0`), admitting one probe request first and restoring full concurrency once that probe succeeds.
- Three consecutive non-transient account failures automatically disable the account (`enabled: false` with a sanitized `disabled_reason` and paused background cookie rotation) until an operator re-enables or re-imports it.

## Multi-provider captcha pool and fault isolation

Flow generation requests obtain reCAPTCHA v3 tokens through the thread-safe `CaptchaPool` (`internal/adapter/flow/captcha_pool.go` and `internal/config/captcha_pool.go`):

- Supported providers: `yescaptcha`, `capsolver`, `captcha.run`, and `2captcha` (both v2 JSON task API and legacy v1 `in.php` and `res.php`).
- Configured through `providers.flow.captcha_pool` (with `providers.flow.captcha_strategy` set to weighted `balanced` selection or priority-ordered `failover`) or single-slot `providers.flow.captcha`. API keys resolve from encrypted vault entries (`vault_key`) or config (`api_key`).
- Each captcha HTTP call routes through the target Flow account's configured `proxy_url` (respecting `providers.flow.bypass_proxy`), ensuring proxy IP consistency with the upstream Flow session.
- Unhealthy captcha slots enter short or long timed cooldowns automatically based on error classification, and read-only pool health is served at `GET /console/api/flow/captcha-status`.
- Captcha service failures (zero captcha balance, invalid captcha API key, provider HTTP 4xx/5xx, or solve timeouts) are fault-isolated from Flow accounts and never penalize Flow account health, cooldown state, or consecutive-failure counters.

## Image and video generation and reference cache

`Adapter` lazily creates a `PINHOLE` project (`jHPbke`) per account and caches its UUID in SQLite `flow_projects` under a per-account mutex.

### Image generation and `flow_ref_media_cache`

- Models: `gemini-3.1-flash-image` (`1k`, `-2k`, `-4k`, `-8k`, and orientation aliases) across 12 aspect ratios (`1:1`, `3:4`, `4:3`, `9:16`, `16:9`, `2:3`, `3:2`, `4:5`, `5:4`, `21:9`, `1:4`, `4:1`). Unsupported ratios fail fast during validation with zero upstream or captcha calls.
- Output batching: `n` or `extra.image_count` (`1` to `4`) generates up to four images in one base `ogiZ0b` (`BELUGA`) call using a single base captcha solve.
- Reference image caching: Accepts `0` to `14` staged reference images (`image/jpeg`, `image/png`, `image/webp`); counts above 14 fail offline with `invalid_parameter`. Uploads run up to 6-way concurrently via RPC `maseQ` with in-process singleflight deduplication and persist in SQLite `flow_ref_media_cache` keyed by `(account_id, project_id, asset_sha256)`.
- Upsampling: `2k` (`resolution=1`) and `4k` (`resolution=2`) outputs upsample concurrently via RPC `SPrCad` (handling URL and Base64 payloads). `8k` (`resolution=3`) outputs upsample via RPC `LcEY2c` paired with `as29s` media URL resolution.

### Video generation

- Models: `omni-1.2-flash` (`3s` to `10s` on `Free`, `11s` to `15s` on `Plus` and above), `omni-1.2-flash-extend` (`3s` to `10s` extension via resumable video upload), and `veo-3.1-lite` (`4s`, `6s`, `8s`).
- Supported modes: text-to-video (`YhhmEf`), start-frame image-to-video (`eb1hJf`), first-and-last-frame interpolation (`nprQif`), multi-reference video with up to 3 reference images (`MZZa6b`), and video extension (`fZytfe`).
- Video operations transition to `Committed` once accepted and poll account-affinely via RPC `jwpduf` and `as29s`.

## SQLite submit journal (`flow_submit_journal`)

`Journal` (`internal/adapter/flow/journal.go`) manages `flow_projects`, `flow_submit_journal`, `flow_ref_media_cache`, and `flow_request_logs` inside the SQLite database:

- Prior to sending a generation RPC, `ClaimInFlight` writes an `in_flight` row keyed by the SHA-256 digest of `idempotency_key` (`idem_hash`) pinned to `(account_id, job_id, project_id, model)`.
- Outcomes transition the row to `completed` (persisting resolved media URLs), `failed` (persisting sanitized error code and message), or `uncertain` on network timeouts or interrupted responses.
- During timeout recovery or server restart (`Engine.Recover`), `Poll` and `Reconcile` look up the `flow_submit_journal` record on the original account so in-flight or uncertain jobs reconcile without resubmitting to another account or double-deducting credits.

## CLI and `/console` management

- **CLI subcommands**:
  - `difflo auth flow-login`: Imports exported Flow cookies (from file or stdin), verifies session validity, and stores encrypted credentials in `vault.enc`.
  - `difflo quota`: Displays cached or live-synced (`--sync=true`) account balances, Flow tiers, and reset timestamps.
  - `difflo doctor`: Reports runtime readiness, master-key source, vault integrity, and configured Flow pool counts.
- **`/console` HTTP endpoints**: Protected by gateway Bearer `api_token` when configured:
  - Account CRUD and batch import/export: `GET|POST /console/api/flow/accounts`, `POST /console/api/flow/accounts/batch-import`, `GET /console/api/flow/accounts/export`, `PATCH|PUT|DELETE /console/api/flow/accounts/{account_id}`, and `POST /console/api/flow/accounts/{account_id}/enable` and `/disable`.
  - Read-only captcha and rotation telemetry: `GET /console/api/flow/captcha-status` and rotation fields on `/console/api/flow/accounts`.
  - Test Generation: `GET /console/api/flow/test-models`, `POST /console/api/flow/test-generate`, `GET /console/api/flow/test-jobs`, `GET /console/api/flow/test-jobs/{job_id}`.
  - Sanitized SQLite request logs: `GET /console/api/request-logs` (unified multi-provider view, latest 1000 entries) and `GET /console/api/flow/request-logs` (Flow-filtered compatibility view).
