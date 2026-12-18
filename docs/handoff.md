# Difflo Project Handoff

## 1. Mission & Positioning
**Difflo** is a local-first, self-hosted **Go** media gateway ("One flow for every image and video model") inspired by `yetone/magpie`, built specifically for AI image and video creation models.

- **Zero web scraping / reverse engineering**: Subscription pooling connects strictly through official Remote MCP servers (OAuth 2.1) and official vendor CLIs with isolated per-account credential sandboxes, backed by pay-as-you-go APIs.
- **Dual consumers**: Serves both **MuseFlow** (`backend/core-api/app/integration/routing/`) as a unified media gateway and external Coding/Design Agents via REST + Dual-Mode MCP.

## 2. Authoritative References (Do Not Duplicate)
- Repository (GitHub, private): `https://github.com/HuangYuChuh/difflo` (commit `0883d87` on `main`)
- Local Windows workspace: `C:\AI_Project\Difflo`
- Mac mini workspace (already authorized in `Gemini.app`): `/Users/kelin/Documents/AI_Project/Difflo`
- Architecture spec: `docs/architecture.md`
- Repository rules: `AGENTS.md`
- Core Go scaffold (all tests passing on Windows `go1.26.3` & Mac mini `go1.26.3 darwin/arm64`):
  - `cmd/difflo/main.go`
  - `internal/domain/types.go`
  - `internal/adapter/adapter.go`
  - `internal/ledger/ledger.go`
  - `internal/router/planner.go` & `internal/router/planner_test.go`
  - `internal/gateway/server.go`

## 3. Infrastructure Already Prepared
- **Mac mini (`kelin@100.69.194.43` over Tailscale)**:
  - `go1.26.3 darwin/arm64` installed at `~/.local/go` and symlinked to `~/.local/bin/go`, plus APFS-cloned into `~/.config/gemini-worker/devtools-template/go`.
  - `gemini-worker` (`~/Documents/AI_Project/gemini-worker`, synced to `HuangYuChuh/oh-my-agent-skills` commit `6e3a078`) upgraded to:
    - **24-hour max timeout ceiling (`MAX_TIMEOUT_SEC = 86400`)**
    - **Native `go` JIT tool module (`--tools go,gh`)**
    - Full 59-test suite passing on Mac mini; server restarted and verified via `delegate.py doctor`.
  - `~/Documents/AI_Project` is already in `Gemini.app` (`user3`) `connected_folders`, so `~/Documents/AI_Project/Difflo` requires no extra folder permission prompts.
- **Note on local Windows git remote**: `C:\AI_Project\Difflo` was created locally before pushing via Mac mini. In this fresh `Difflo` workspace (outside MuseFlow's git-gate), bind `origin` to `https://github.com/HuangYuChuh/difflo.git` and align `main` with `origin/main` first.

## 4. Suggested Skills
- `gemini-worker`: Delegate long-horizon Go implementation/testing runs (up to `--timeout 86400`, `--dir ~/Documents/AI_Project/Difflo --tools go,gh`) to Mac mini `Gemini.app`.
- `poteto-mode` / `architect` / `tdd`: Maintain strict Go type discipline, pure routing logic, and fixture-backed adapter contract tests.

## 5. Immediate Next Steps for the New Workspace Agent
1. **Sync Windows local git remote & verify 24h + Go smoke test**:
   - In `C:\AI_Project\Difflo`, bind `origin` to `https://github.com/HuangYuChuh/difflo.git` and align with `origin/main` (including committing `docs/handoff.md` if desired or keeping it synced).
   - Run a quick smoke test via `gemini-worker` (`--dir ~/Documents/AI_Project/Difflo --tools go,gh --timeout 86400`) verifying `go test ./...` inside `Gemini.app`'s sandbox.
2. **Collect real official CLI/MCP fixtures (`docs/fixtures/`)**:
   - Capture real command output, auth isolation behavior, and error JSON from:
     - **LibTV** official Remote HTTP MCP (OAuth 2.1 DCR+PKCE; reference MuseFlow's `app/integration/ai_providers/libtv/`).
     - **Dreamina / 即梦** official `dreamina` CLI.
     - **Kling / 可灵** uses [official Remote MCP](fixtures/kling/README.md). Verify upload and result hosts for each region before enabling generation.
3. **Implement Phase 1 Core Engine**:
   - `internal/engine`: Two-phase async job state machine (`Preparing` retryable across accounts vs `Committed` account-affine polling & timeout reconciliation, preventing double credit deductions).
   - `internal/ledger`: SQLite-backed shadow credit ledger + concurrency slot locks + cooldown circuit breaker.
   - `internal/vault`: AES-256-GCM encrypted credential store.
   - Bind first official provider adapter + Dual-Mode MCP (`generate_image`, `submit_video_job`, `get_media_job`).
