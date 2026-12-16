# Difflo Repository Rules

## Mission
Difflo is a single-binary Go gateway for AI image and video creation models. It pools official subscription channels (Remote MCP / official CLI) and pay-as-you-go APIs behind a unified asynchronous REST and MCP interface.

## Non-Negotiable Constraints
1. **No web reverse engineering**: Never add browser automation, cookie scrapers, or unofficial web private-API hacks to core adapters. All subscription adapters must use official Remote MCP endpoints or official CLI binaries with per-account isolated home/config directories.
2. **No double deduction**: Once an adapter transitions a job from `prepare` to `committed` with an upstream job ID, the gateway must never blindly resubmit to another account on network timeout; it must poll or reconcile on the original account.
3. **Secret hygiene**: Encrypt all stored tokens and credentials at rest. Never log raw OAuth tokens, refresh tokens, cookies, or API keys in stdout, logs, error messages, or API responses.
4. **Fail loudly**: Do not swallow errors or return fabricated placeholder media. Surface structured domain errors at system boundaries.
5. **Pure routing core**: Keep `internal/router` deterministic and free of network/database I/O so every routing policy is exhaustively covered by fast unit tests.

## Directory Layout
- `cmd/difflo/`: CLI entrypoint (`serve`, `version`, `doctor`, `quota`).
- `internal/domain/`: Core types for jobs, media assets, accounts, credit buckets, capabilities, and route modes.
- `internal/adapter/`: Official provider adapter interface (`Prepare`, `Submit`, `Poll`, `Reconcile`, `Quota`).
- `internal/router/`: Deterministic route planner (`smart_burn`, `smart_value`, `smart_fast`, `order`).
- `internal/ledger/`: Shadow credit ledger, concurrency slot locks, and cooldown tracking.
- `internal/gateway/`: HTTP REST server and MCP server layer.
- `docs/`: Architecture specification and provider contract fixtures.

## Local Verification
```sh
go test -v ./...
go build ./cmd/difflo
```
