# Difflo

**One flow for every image and video model.**  
A local-first, self-hosted Go gateway that pools your official AI creation subscriptions (LibTV, Dreamina/即梦, Kling/可灵, Vidu) alongside pay-as-you-go APIs, and routes image/video generation through one unified REST & MCP interface.

## Core Principles

- **Zero web scraping or reverse engineering**: Connects strictly through official Remote MCP servers (OAuth 2.1) and official CLI tools with isolated per-account credential sandboxes, backed by pay-as-you-go APIs.
- **Two-phase async state machine**: Separates `prepare` (retryable across accounts on upload/validation error) from `committed` (strict account affinity polling and reconciliation, preventing double credit deductions).
- **Credit-aware smart routing (`smart_burn`)**: Drains expiring daily free credits first, then expiring monthly subscription credits, then off-peak/relax free queues, and finally falls back to pay-as-you-go APIs.
- **Single binary distribution**: Compiled with Go for macOS, Windows, and Linux with zero external runtime dependencies.

## Quick Verification

```sh
go test ./...
go run ./cmd/difflo version
go run ./cmd/difflo serve --addr 127.0.0.1:3426
```

## Documentation

- [Architecture Specification](docs/architecture.md)
- [Repository Rules](AGENTS.md)
