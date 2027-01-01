# Google Flow (`web_session`) Contract Fixtures

Sanitized request/response contract samples for Difflo's built-in `flow` provider (`channel: web_session`). Every sample uses explicit placeholders (`alice@example.com`, `REDACTED_COOKIE`, `REDACTED_TOKEN`, `REDACTED_CAPTCHA_KEY`, deterministic UUIDs, and `__MEDIA_BASE__`) and contains zero real credentials.

Contract tests in `internal/adapter/flow/fixtures_contract_test.go` load all JSON files in this directory, verify valid JSON and redaction hygiene, and run them through the real parsers in `internal/adapter/flow`.

## Fixture Files

| File | Coverage |
| --- | --- |
| `session_rotate_and_projects.json` | `/RotateCookies` renewal and `/projects` bootstrap HTML (`bl`, `FdrFJe`, `SNlM0e`, `oPEP7c`) |
| `project_create.json` | `PINHOLE` project creation (`jHPbke`) and SQLite `flow_projects` reuse |
| `image_generate_and_upload.json` | Reference image upload (`maseQ`), single/multi-image generation (`ogiZ0b`, `n` / `extra.image_count` 1–4, up to 14 reference images), and media URL resolution (`as29s`) |
| `video_generate.json` | Video generation across `omni-1.2-flash`, `omni-1.2-flash-extend`, and `veo-3.1-lite` (text, start frame, first/last frame, multi-reference up to 3 images, extend via resumable video upload), plus status polling (`jwpduf`) |
| `quota_and_tiers.json` | Balance and subscription tier query (`nzlxg`) across `Free`, `Plus`, `Ult`, and `Ultra` (both list and map payload shapes) |
| `captcha_providers.json` | Create-task and poll-result contracts for `yescaptcha`, `capsolver`, `captcha.run`, and `2captcha` (v2 and legacy v1) |

## RPC Reference (`internal/adapter/flow`)

| RPC ID | Purpose |
| --- | --- |
| `jHPbke` | Create `PINHOLE` project (`Difflo`) and persist UUID in `flow_projects` |
| `nzlxg` | Query live remaining credits, subscription tier (`Free`/`Plus`/`Ult`/`Ultra`), and reset timestamp |
| `maseQ` | Upload staged reference image (`image/png`, `image/jpeg`, `image/webp`) |
| `ogiZ0b` | Image generation (`BELUGA` / `gemini-3.1-flash-image*`, 1k/2k/4k/8k, `n` 1–4) |
| `SPrCad` | Image upsampling for `2k` (`resolution=1`) and `4k` (`resolution=2`), supporting URL and Base64 responses |
| `LcEY2c` | Image upsampling for `8k` (`resolution=3`), supporting direct URL/Base64 or async UUID polled via `as29s` |
| `as29s` | Resolve generated/upsampled media UUID to downloadable URL/data and check uploaded video status |
| `YhhmEf` | Text-to-video generation (`veo-3.1-lite` / `omni-1.2-flash`) |
| `eb1hJf` | Start-frame image-to-video (`veo-3.1-lite`) |
| `nprQif` | First/last-frame interpolation video (`veo-3.1-lite`) |
| `MZZa6b` | Multi-reference video (`veo-3.1-lite` 8s / `omni-1.2-flash`) |
| `fZytfe` | Extend video (`omni-1.2-flash-extend`, 3s–10s) |
| `jwpduf` | Poll video generation operation status |

## Tier Routing Rules (`internal/domain/flow_tier.go`)

| Tier | Numeric Enum | Allowed Capabilities |
| --- | --- | --- |
| `Free` | `0`, `3` | 1K/2K image generation, `veo-3.1-lite` (4s/6s/8s), `omni-1.2-flash` (3s–10s) |
| `Plus` | `1` | All `Free` capabilities plus `omni-1.2-flash` 11s–15s video generation |
| `Ult` | `2` | All `Plus` capabilities plus 4K image generation |
| `Ultra` | `8` | All `Ult` capabilities plus 8K image generation |

When a request requires a higher tier than an account's synced tier, `flow.Adapter` returns `adapter.ErrCandidateIneligible` during `Prepare` with zero billing impact so the router skips to the next eligible account.

## Captcha Providers (`providers.flow.captcha`)

Global captcha configuration applies to all Flow accounts, and captcha HTTP requests follow each account's configured proxy (`proxy_url` / `bypass_proxy`).

- `yescaptcha` (default host `api.yescaptcha.com`, default task `RecaptchaV3TaskProxylessM1S9`)
- `capsolver` (default host `api.capsolver.com`, default task `ReCaptchaV3EnterpriseTaskProxyLess`)
- `captcha.run` (default host `api.captcha.run`, default task `ReCaptchaV3`)
- `2captcha` (default host `api.2captcha.com`, default task `RecaptchaV3TaskProxyless`; also supports legacy v1 `in.php`/`res.php`)

## Operational Notes

- **Quota sync**: Startup and every 5 minutes by default (`--quota-sync-interval 5m`).
- **Cookie rotation**: Background `SessionManager` renews cookies via `/RotateCookies` and `/projects` with exponential backoff, marking expired sessions for re-import via `difflo auth flow-login` or the web console.
- **SQLite submit journal**: `flow_submit_journal` uses a SHA-256 `idem_hash` lock to prevent double deduction across timeouts and restarts; uncertain submissions stay account-affine.
- **Local web console**: Served at `/console` (reusing gateway Bearer auth), providing Flow account management, batch import/export, a test generation page (`/console/api/flow/test-generate`), and the most recent 1000 sanitized request logs (`/console/api/flow/request-logs`).

## Live Account Verification (`DIFFLO_LIVE_FLOW=1`)

Offline tests (`go test -race -count=1 ./...`) skip live Flow verification automatically. To run end-to-end image and video generation against a real Google Flow account and captcha key:

| Env Var | Required | Description |
| --- | --- | --- |
| `DIFFLO_LIVE_FLOW` | Yes | Must be `1` to enable `TestLiveFlowSmoke` |
| `DIFFLO_FLOW_COOKIES` | Yes* | Raw Flow cookies (JSON export or `Cookie` header) |
| `DIFFLO_FLOW_COOKIE_FILE` | Yes* | Alternative path to a file containing Flow cookies (*provide either `DIFFLO_FLOW_COOKIES` or `DIFFLO_FLOW_COOKIE_FILE`) |
| `DIFFLO_FLOW_CAPTCHA_KEY` | Yes | API key for the configured captcha provider |
| `DIFFLO_FLOW_CAPTCHA_PROVIDER` | No | `yescaptcha` (default), `capsolver`, `captcha.run`, or `2captcha` |
| `DIFFLO_FLOW_CAPTCHA_BASE_URL` | No | Optional captcha API base URL override |
| `DIFFLO_FLOW_CAPTCHA_TASK_TYPE` | No | Optional captcha task type override |
| `DIFFLO_FLOW_PROXY` | No | Optional HTTP/HTTPS/SOCKS5 proxy URL for the test account |
| `DIFFLO_FLOW_ENDPOINT` | No | Optional Flow base URL override |
| `DIFFLO_FLOW_IMAGE_MODEL` | No | Image model (default `gemini-3.1-flash-image`) |
| `DIFFLO_FLOW_VIDEO_MODEL` | No | Video model (default `veo-3.1-lite`) |
| `DIFFLO_FLOW_VIDEO_DURATION_SEC` | No | Optional video duration override in seconds |
| `DIFFLO_FLOW_OUTPUT_DIR` | No | Optional directory to save downloaded media outputs |

```sh
DIFFLO_LIVE_FLOW=1 \
DIFFLO_FLOW_COOKIE_FILE=/path/to/cookies.json \
DIFFLO_FLOW_CAPTCHA_PROVIDER=yescaptcha \
DIFFLO_FLOW_CAPTCHA_KEY=YOUR_CAPTCHA_KEY \
go test -v -count=1 -timeout 15m -run '^TestLiveFlowSmoke$' ./internal/e2e
```
