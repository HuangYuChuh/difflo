<div align="center">

[English](README.md) | [简体中文](README.zh-CN.md) | [日本語](README.ja.md) | [繁體中文](README.zh-TW.md) | [한국어](README.ko.md) | [Español](README.es.md)

</div>

> [!NOTE]
> This translation is maintained by the community. If you find errors, PRs are welcome!
> Synced with [`README.md`](README.md) (`v0.1.0`).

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

[![Release v0.1.0](https://img.shields.io/github/v/release/HuangYuChuh/difflo?color=blue)](https://github.com/HuangYuChuh/difflo/releases/tag/v0.1.0)
[![Go 1.26+](https://img.shields.io/badge/Go-00ADD8.svg?logo=go&logoColor=white)](go.mod)
[![MCP Server](https://img.shields.io/badge/MCP-Model_Context_Protocol-purple.svg?logo=plug&label=MCP)](internal/mcp/)
[![Pure-Go SQLite](https://img.shields.io/badge/SQLite-003B57?style=flat&logo=sqlite&logoColor=white)](internal/ledger/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

</div>

**Difflo**는 공식 크리에이티브 AI 구독 계정과 종량제(Pay-as-you-go) API를 하나로 풀링(Pooling)하여 AI 에이전트, 크리에이티브 스튜디오 및 사내 미디어 플랫폼에 통합 비동기 REST, OpenAI 호환 API, Model Context Protocol(MCP) 인터페이스를 제공하는 오픈소스 셀프 호스팅 AI 이미지·비디오 생성 게이트웨이입니다. Go 언어로 작성된 CGO 의존성 없는 단일 바이너리로 배포되며, 2단계 비동기 작업 상태 머신을 통해 타임아웃 시 발생하는 크레딧 이중 차감을 방지하고 크레딧 만료 주기를 인식하는 결정론적 스마트 라우팅으로 구독 효율(ROI)을 극대화합니다.

## 빠른 시작 (Quick Start)

### 방법 1: 사전 빌드 단일 바이너리 다운로드 (`v0.1.0`, 의존성 제로)

[GitHub Releases (`v0.1.0`)](https://github.com/HuangYuChuh/difflo/releases/tag/v0.1.0)에서 플랫폼별 Zero-CGO 아카이브(`darwin/arm64`, `darwin/amd64`, `windows/amd64`, `linux/amd64`, `linux/arm64`)를 내려받아 `SHA256SUMS.txt`로 검증한 뒤 초기화 및 실행합니다:

```bash
./difflo init
./difflo doctor
./difflo serve
```

`difflo init`은 `~/.difflo/difflo.json`과 `0600` 권한의 AES-256 `master.key`를 자동 생성하며 이후 명령에서 자동으로 설정을 탐색합니다.

### 방법 2: 소스에서 직접 빌드

**Go 1.26.3 이상**이 필요합니다(CGO 및 외부 런타임 의존성 없음):

```bash
git clone https://github.com/HuangYuChuh/difflo.git
cd difflo
go build -o difflo ./cmd/difflo
./difflo version
```

영구 SQLite WAL 저장소(크레딧 원장 및 장애 복구용 작업 상태 모두 저장)를 활성화하여 통합 HTTP 게이트웨이(`REST` + `SSE` + `OpenAI` + `Streamable HTTP MCP`)를 실행합니다:

```bash
./difflo serve --addr 127.0.0.1:3426 --db ./difflo.db
```

다른 터미널에서 헬스 체크 엔드포인트를 확인합니다:

```bash
curl -s 127.0.0.1:3426/healthz
```

또는 코딩·디자인 에이전트(Claude Desktop, Cursor, Windsurf 및 커스텀 MCP 호스트)를 위해 로컬 `stdio` MCP 서버로 직접 실행할 수 있습니다:

```bash
./difflo mcp --db ./difflo.db
```

## 핵심 기능

- **공식 채널 전용 계정 풀링 (웹 스크래핑 제로)**: 공식 Remote HTTP MCP 서버(`OAuth 2.1` RFC 9728 자동 탐색 + DCR + PKCE), 계정별로 격리된 자격 증명 샌드박스에서 실행되는 공식 벤더 CLI 바이너리, 그리고 공식 종량제 폴백 API만을 통해 연결합니다. `v0.1.0`에는 **Dreamina(即梦 공식 CLI)**, **LibTV(공식 Remote HTTP MCP: `mcp.liblib.tv/mcp`)**, **종량제 OpenAI 호환 API**(중국 국내 엔드포인트 기본 직결 `bypass_proxy` 지원)가 내장되어 있으며 **Kling(可灵)**과 **Vidu**는 로드맵에 포함되어 있습니다.
- **이중 차감 방지 2단계 상태 머신 및 SQLite 장애 복구**: 계정 간 재시도가 안전한 사전 검증·스테이징 단계(`preparing`, 과금 영향 없음)와 업스트림 작업 확정 단계(`committed`, `(provider, account_id)`에 고정)를 분리합니다. 작업 스냅샷, `SubmitAttempted` 플래그, `UpstreamReceipt`가 SQLite(`engine_jobs`)에 영구 저장되며, 재시작 시 `Engine.Recover`가 원래 계정에서 자동으로 대사(Reconcile) 복구를 수행해 작업 유실과 이중 과금을 차단합니다.
- **크레딧 인식 결정론적 스마트 라우팅**: I/O가 전혀 없는 순수 함수 라우터(`internal/router`)가 소멸 주기가 다른 4가지 크레딧 버킷(`daily_free`, `monthly_sub`, `relax_free`, `payg_cash`)에 걸쳐 4가지 내장 라우팅 전략을 제공합니다:
  - `smart_burn` *(기본값)*: 24시간마다 초기화되는 `daily_free` 크레딧을 가장 먼저 소진하고, 이어서 리셋까지 남은 시간 대비 소진 긴급도(`remaining / hours_until_reset`)가 높은 `monthly_sub`, 무과금 오프피크 큐인 `relax_free`, 마지막으로 종량제 `payg_cash` 순으로 라우팅합니다.
  - `smart_value`: 배치 워크로드를 위해 무과금 오프피크 큐 `relax_free`와 `daily_free`를 우선 배정하여 월간 구독 크레딧과 현금 잔액을 절약합니다.
  - `smart_fast`: `(success_rate^2 * (60 / ewma_latency_sec)) / (1 + 0.25 * queue_depth)` 공식을 기반으로 응답 속도와 성공률이 가장 뛰어난 활성 계정을 선택합니다.
  - `order`: 운영자가 지정한 계정 `priority` 우선순위에 따라 엄격하게 라우팅하며 장애 시 자동 페일오버합니다.
- **미디어 스테이징, 드라이런 견적 및 로컬 영속화**: 콘텐츠 주소 지정 `internal/staging` 저장소로 매직 바이트 검증 기반 레퍼런스 업로드(`POST /v1/media/assets`), 생성 결과 미디어 로컬 저장·서빙(`GET /v1/media/assets/{asset_id}`, 백그라운드 GC 지원), 무과금 능력·비용 견적(`POST /v1/media/quote`)을 제공합니다.
- **통합 REST, SSE, OpenAI 호환 및 듀얼 모드 MCP 인터페이스**: 비동기 미디어 작업 오케스트레이션(`POST /v1/media/jobs` + 실시간 SSE `/events`), OpenAI 동기 이미지 생성 래퍼(`POST /v1/images/generations`), 비루프백 바인딩 시 필수 Bearer 인증, 그리고 `stdio`와 Streamable HTTP(`POST /mcp`)를 모두 지원하는 MCP 서버를 제공합니다.
- **섀도우 크레딧 원장 및 동시성 보호**: 내장 `MemoryLedger`와 순수 Go 기반 SQLite WAL `SQLiteLedger`가 동시성 슬롯 락, EWMA 지연/헬스 지표, 실시간 잔액 동기화, 쿨다운 서킷 브레이커, 하프 오픈 단일 슬롯 프로브를 관리합니다.
- **AES-256-GCM 암호화 볼트 및 통합 마스킹**: 자격 증명을 `AES-256-GCM`(12바이트 랜덤 Nonce + 키 바인딩 AAD)으로 암호화하고(`MemoryVault` 및 `0600` 원자적 저장 `FileVault`), `SecretString` 제로화와 통합 `vault.Redact` 마스킹으로 로그·오류·응답 유출을 차단합니다.

## 아키텍처 및 동작 원리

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

### 2단계 작업 수명 주기

| 단계 (`Phase`) | 과금 영향 | 실패 및 타임아웃 처리 동작 |
| :--- | :--- | :--- |
| `queued` | 없음 | 작업이 접수되어 계정 및 동시성 슬롯 할당을 대기합니다. |
| `preparing` | **과금 없음** | 사전 파라미터 검증 및 레퍼런스 스테이징. 오류 발생 시 슬롯을 즉시 해제하고 다음 후보 계정으로 자동 페일오버합니다. |
| `committed` | **계정 고정** | 업스트림 영수증/작업 ID 발급 완료. 작업이 `(provider, account_id)`에 고정되며 다른 계정으로 절대 재제출하지 않습니다. |
| `running` | 계정 고정 | 동일 계정에서 친화성 폴링(Affinity Polling)을 수행하며 실시간 진행률(`0–100`)을 방출합니다. |
| `reconciling` | 계정 고정 | 커밋 후 네트워크/CLI 타임아웃 발생 시 진입하며, 동일 계정의 업스트림 작업 내역을 조회하여 이중 과금을 방지합니다. |
| `succeeded` / `failed` / `canceled` | 정산 완료 | 종료 상태. 동시성 슬롯을 해제하고 섀도우 원장에 크레딧 사용량을 최종 정산합니다. |

## 설치 및 사용법

### 소스 빌드 및 테스트 검증

```bash
# 전체 유닛 테스트 및 인프로세스 통합 테스트 실행
go test -v ./...

# 독립 실행형 단일 바이너리 빌드
go build -o difflo ./cmd/difflo
```

### CLI 명령어 레퍼런스

모든 명령어와 플래그는 [`cmd/difflo/main.go`](cmd/difflo/main.go) 구현을 기준으로 검증되었습니다:

| 명령어 | 플래그 | 설명 |
| :--- | :--- | :--- |
| `difflo init` | `--data-dir <dir>`<br>`--force` | `~/.difflo`(또는 `--data-dir`)에 `difflo.json`과 `0600` AES-256 `master.key`를 초기화합니다. |
| `difflo serve` | `--addr 127.0.0.1:3426`<br>`--config <path>`<br>`--data-dir <dir>`<br>`--db <path>`<br>`--reclaim-interval 30s`<br>`--quota-sync-interval 5m` | 통합 HTTP 서버(REST, SSE, OpenAI, `POST /mcp`)를 시작하며 백그라운드 리스 회수, 실시간 잔액 동기화, 재시작 복구를 수행합니다. 비루프백 `--addr` 바인딩 시 `api_token` 또는 `DIFFLO_API_TOKEN`이 필수입니다. |
| `difflo mcp` | `--config <path>`<br>`--data-dir <dir>`<br>`--db <path>` | `stdio`(`stdin`/`stdout`)를 통해 MCP JSON-RPC 2.0 서버를 실행합니다. |
| `difflo auth` | `set-key` / `list` / `delete` / `libtv-login` | 암호화 볼트 API 키 관리(`--value-env` / `--stdin`) 및 LibTV OAuth 2.1 PKCE 로그인을 수행합니다. |
| `difflo doctor` | `--config <path>`<br>`--data-dir <dir>`<br>`--db <path>` | 런타임 준비 상태, 로드된 어댑터, 마스터 키 출처 및 계정 수를 진단합니다. |
| `difflo quota` | `--config <path>`<br>`--data-dir <dir>`<br>`--db <path>`<br>`--sync=true` | 실시간 잔액 조회 지원 프로바이더와 동기화하고 마스킹된 쿼터 스냅샷을 출력합니다. |
| `difflo version` | *(없음)* | 현재 Difflo 빌드 버전(예: `difflo 0.1.0`)을 출력합니다. |

### MCP 클라이언트 설정 (`stdio`)

MCP 클라이언트 설정 파일(예: `claude_desktop_config.json` 또는 `.cursor/mcp.json`)에 Difflo를 추가합니다:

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

`difflo serve`가 실행 중일 때는 Streamable HTTP를 지원하는 MCP 클라이언트를 `127.0.0.1:3426/mcp`에 직접 연결할 수도 있습니다.

## API 및 MCP 개요

### HTTP 엔드포인트

[`internal/gateway/server.go`](internal/gateway/server.go) 및 [`internal/gateway/openai.go`](internal/gateway/openai.go)에 구현된 엔드포인트입니다:

| 메서드 및 경로 | 설명 |
| :--- | :--- |
| `GET /healthz` | 서버 상태 및 버전 확인 (`200 OK`, Bearer 인증 제외). |
| `POST /v1/media/assets` | 매직 바이트·크기 검증과 함께 레퍼런스 이미지/비디오를 업로드·등록하고 `asset_id`를 반환. |
| `GET /v1/media/assets/{asset_id}` | 스테이징된 레퍼런스 미디어 또는 로컬 영속화된 생성 결과물 서빙. |
| `POST /v1/media/quote` | 크레딧 차감 없이 적격 계정의 기능 확인 및 비용 견적 순위 드라이런 실행. |
| `POST /v1/media/jobs` | 비동기 `image` 또는 `video` 작업 제출 (`202 Accepted`). `route_mode`, `allow_relax`, `reference_ids`, `Idempotency-Key` 지원. |
| `GET /v1/media/jobs/{job_id}` | 정규화된 작업 단계, `0–100` 진행률, 프로바이더/계정 귀속 정보 및 결과 `media_urls` 조회(재시작 후에도 영구 조회 가능). |
| `GET /v1/media/jobs/{job_id}/events` | `: keepalive` 하트비트가 포함된 실시간 `job.update` Server-Sent Events(`text/event-stream`) 스트리밍. |
| `POST /v1/media/jobs/{job_id}/cancel` | 진행 중인 작업을 취소하고 계정의 동시성 슬롯을 해제. |
| `POST /v1/images/generations` | OpenAI 호환 동기 이미지 생성 엔드포인트 (`size` 값을 정규화된 `aspect_ratio` 및 `resolution`으로 자동 매핑). |
| `POST /mcp` | JSON-RPC 2.0 및 SSE `notifications/progress`를 지원하는 Streamable HTTP MCP 엔드포인트. |

> `api_token`(또는 `DIFFLO_API_TOKEN`)이 설정되었거나 `--addr`가 비루프백 주소에 바인딩된 경우, `GET /healthz`를 제외한 모든 엔드포인트에서 `Authorization: Bearer <token>`이 필요합니다.

#### 예제: 비동기 비디오 생성 작업 제출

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

#### 예제: OpenAI 호환 동기 이미지 생성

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

### MCP 도구 (타임아웃 방지 설계)

[`internal/mcp/tools.go`](internal/mcp/tools.go)에 구현된 MCP 도구 목록입니다:

| MCP 도구 | 실행 모델 | 필수 인자 | 설명 |
| :--- | :--- | :--- | :--- |
| `generate_image` | 블로킹 대기 + `notifications/progress` | `prompt` | MCP 클라이언트 세션이 끊기지 않도록 진행률(`0–100`)을 실시간 스트리밍하면서 이미지를 동기 생성합니다. |
| `submit_video_job` | 비동기 즉시 반환 | `prompt`, `model` | 1~5분이 소요되는 비디오 작업을 큐에 등록하고 즉시 `job_id`를 반환하여 60초 MCP 도구 타임아웃을 방지합니다. |
| `get_media_job` | 즉시 상태 조회 | `job_id` | 정규화된 작업 단계, 진행률 퍼센트, `media_urls` 및 재시도 가능 여부가 포함된 구조화된 오류를 조회합니다. |

## 문서

- [아키텍처 명세서 (`docs/architecture.md`)](docs/architecture.md) — 시스템 토폴로지, 통합 프로토콜 계약, 2단계 상태 머신, 섀도우 크레딧 원장 및 프로바이더 어댑터 매트릭스.
- [저장소 엔지니어링 규칙 (`AGENTS.md`)](AGENTS.md) — 타협할 수 없는 핵심 아키텍처 원칙 (웹 스크래핑 금지, 이중 차감 방지, 시크릿 위생, 순수 결정론적 라우팅).
- [공식 프로바이더 계약 픽스처 (`docs/fixtures/`)](docs/fixtures/) — [LibTV 공식 Remote MCP](docs/fixtures/libtv/README.md) 및 [Dreamina 공식 CLI](docs/fixtures/dreamina/README.md)에 대한 검증된 업스트림 연동 명세.
- [LLM 컨텍스트 인덱스 (`llms.txt`)](llms.txt) — AI 코딩 어시스턴트와 생성형 검색 엔진을 위한 구조화된 프로젝트 색인.

## 기여 및 라이선스

### 기여하기 (Contributing)

Issue와 Pull Request를 언제나 환영합니다! 변경 사항을 제출하기 전에 [`AGENTS.md`](AGENTS.md)를 검토하고 다음 원칙을 준수해 주세요:

1. **공식 채널만 허용**: 브라우저 자동화, 쿠키 스크래핑 또는 비공개 웹 API 리버스 엔지니어링 코드를 추가하지 마세요.
2. **이중 차감 제로**: 모든 어댑터와 엔진 경로에서 `preparing`과 `committed`/`reconciling`의 경계를 엄격히 유지하세요.
3. **시크릿 보안**: 원본 OAuth 토큰, API 키 또는 자격 증명을 로그, 테스트, 오류 응답에 노출하지 마세요.
4. **테스트 검증**: `go test -v ./...`의 모든 테스트를 통과해야 하며 `internal/router`는 순수하고 결정론적으로 유지되어야 합니다.

### 라이선스 (License)

[MIT License](LICENSE)에 따라 배포됩니다.
