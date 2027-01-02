<div align="center">

[English](README.md) | [简体中文](README.zh-CN.md) | [日本語](README.ja.md) | [繁體中文](README.zh-TW.md) | [한국어](README.ko.md) | [Español](README.es.md)

</div>

> [!NOTE]
> This translation is maintained by the community. If you find errors, PRs are welcome!
> [English documentation](README.md)

<div align="center">
  <img src=".github/assets/difflo-banner.gif" alt="Difflo — AI Image & Video Smart Routing Gateway" width="100%" />
</div>

<div align="center">

# Difflo

**One flow for every image and video model.**

[![Latest release](https://img.shields.io/github/v/release/HuangYuChuh/difflo?color=blue)](https://github.com/HuangYuChuh/difflo/releases/latest)
[![Go 1.26+](https://img.shields.io/badge/Go-00ADD8.svg?logo=go&logoColor=white)](go.mod)
[![MCP Server](https://img.shields.io/badge/MCP-Model_Context_Protocol-purple.svg?logo=plug&label=MCP)](internal/mcp/)
[![Pure-Go SQLite](https://img.shields.io/badge/SQLite-003B57?style=flat&logo=sqlite&logoColor=white)](internal/ledger/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

</div>

**Difflo**는 공식 크리에이티브 AI 구독 채널, 내장 Google Flow 세션 풀, 종량제(Pay-as-you-go) API를 하나로 묶어 통합 비동기 REST API, OpenAI 호환 이미지 엔드포인트, 로컬 멀티 프로바이더 웹 콘솔 `/console`, 듀얼 모드 Model Context Protocol(MCP) 서버로 제공하는 오픈소스 셀프 호스팅 AI 이미지·비디오·오디오 생성 게이트웨이입니다. Go 언어로 작성된 CGO 의존성 없는 단일 바이너리로 배포되며, 2단계 비동기 작업 상태 머신으로 타임아웃 시 크레딧 이중 차감을 방지하고 크레딧 만료 주기를 인식하는 결정론적 스마트 라우팅을 수행합니다.

## 빠른 시작 (Quick Start)

### 방법 1 · 미리 빌드된 실행 파일 다운로드

[GitHub Releases](https://github.com/HuangYuChuh/difflo/releases/latest)에서 사용 중인 플랫폼(`darwin/arm64`, `darwin/amd64`, `windows/amd64`, `linux/amd64`, `linux/arm64`)에 맞는 압축 파일을 다운로드합니다. `SHA256SUMS.txt`로 검증한 뒤 압축을 풉니다. 처음 설치할 때는 다음 명령으로 초기화하고 실행합니다.

```bash
./difflo init
./difflo doctor
./difflo serve
```

`difflo init`은 `~/.difflo/difflo.json`과 `0600` 권한의 AES-256 `master.key`를 자동 생성하며 이후 명령에서 자동으로 설정을 탐색합니다.

업그레이드할 때는 Difflo를 중지하고 데이터 디렉터리(`master.key`, `vault.enc`, `flow_accounts.enc`, `kling_accounts.enc` 포함)와 별도로 저장한 SQLite 데이터베이스(`difflo.db`)를 백업한 뒤 실행 파일을 교체하세요. 기존 `difflo.json`은 그대로 유지합니다. 기존 설정에 Google Flow 또는 Kling을 추가하려면 `difflo.example.json`에서 `providers.flow` 또는 `providers.kling` 섹션을 복사하거나(예시 계정은 기본적으로 비활성화됨), `/console`에서 직접 Flow 및 Kling 계정을 관리할 수 있습니다.

### 방법 2 · 소스에서 직접 빌드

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

- **다중 채널 풀링 및 Kling 이중 리전 생성**: **Dreamina**는 공식 `dreamina` CLI(`official_cli`), **LibTV**와 [**Kling**](docs/fixtures/kling/README.md)은 공식 Remote MCP(`official_mcp`, OAuth 2.1 DCR + PKCE), [**Google Flow**](docs/fixtures/flow/README.md)는 내장 `web_session` 풀로 연결하며 종량제 **OpenAI 호환 API**(`official_api`)도 지원합니다. Kling은 기존 `/mcp` 권한을 유지한 채 중국(`https://klingai.com/mcp/plugin`, 기본 직접 연결)과 글로벌(`https://kling.ai/mcp/plugin`, 기본 프록시 준수) 양쪽 리전 생성을 모두 지원하며, 명시적 OAuth 생성 동의, 연결 시점 SSRF 방어 동적 CDN 다운로드, 과금 전 비청구 오류 분류(`TASK.PointNotEnough`, HTTP `401`, HTTP `429`, HTTP `403`/권한 사전 검증, JSON-RPC `-32602` 즉시 실패), 암호화된 `kling_accounts.enc` 무중단 핫리로드, 60초 `who_am_i`/`tools/list` 캐싱을 제공합니다.
- **Google Flow 세션 풀 (`provider: flow`, `channel: web_session`)**: 다중 계정 풀, 시작 시 및 5분 주기 쿼터 동기화, 구독 티어 라우팅(`Free`, `Plus`, `Ult`, `Ultra`, `Ult`/`Ultra` 이미지 무과금 회계 포함), 실시간 상태와 마스킹된 감사 로그를 제공하는 백그라운드 쿠키 로테이션, 계정별 프록시를 따르는 4개 프로바이더 캡차 로드밸런싱·페일오버 풀(`yescaptcha`, `capsolver`, `captcha.run`, `2captcha`), 다중 이미지(`n` / `extra.image_count`)·최대 14장 레퍼런스 업로드·2K/4K/8K 업샘플링 이미지 생성, 비디오 생성(`omni-1.2-flash`, `omni-1.2-flash-extend`, `veo-3.1-lite`), `difflo auth flow-login`을 지원합니다(계약 픽스처는 [`docs/fixtures/flow/README.md`](docs/fixtures/flow/README.md) 참고).
- **멀티 프로바이더 로컬 웹 콘솔 (`/console`)**: Bearer 인증으로 보호되는 로컬 관리 콘솔로, `difflo.json`을 덮어쓰지 않고 암호화된 `flow_accounts.enc` 및 `kling_accounts.enc` 기반으로 Flow와 Kling 계정을 관리하며, 웹 기반 Kling OAuth 로그인 및 무중단 핫리로드, 통합 테스트 생성 페이지(이미지, 비디오, Kling 4.5 Preview 드래프트 최종화, 오디오), 읽기 전용 Flow 캡차 풀 및 쿠키 로테이션 상태, 통합 SQLite 요청 로그(`/console/api/request-logs`)를 제공합니다.
- **Kling 확장 제작 도구**: 전용 REST 서브라우트(`/v1/providers/kling/tools`, `/elements`, `/motions`, `/voices`, `/audio-edit`)와 9개의 매칭 MCP 도구(`element_list`, `element_get`, `element_create`, `element_update`, `element_delete`, `motion_library_list`, `voice_list`, `voice_create`, `audio_edit`)를 제공하며 각 계정의 실시간 또는 캐시된 `tools/list`로 동적 게이팅됩니다.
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
        A4["Operators (/console Web UI)"]
    end

    subgraph Difflo["Difflo Single Binary (Go)"]
        GW["Unified Gateway, /console & Dual-Mode MCP"]
        RT["Deterministic Router (smart_burn / value / fast / order)"]
        ENG["Two-Phase Job Engine (preparing -> committed -> reconciling)"]
        LDG["Shadow Credit Ledger (Memory / Pure-Go SQLite WAL)"]
        VLT["Encrypted Vault (AES-256-GCM + Secret Redaction)"]
    end

    subgraph Channels["Upstream Channels"]
        C1["Official Remote MCP (OAuth 2.1: LibTV, Kling CN & Global)"]
        C2["Official CLI (Dreamina)"]
        C3["Pay-as-you-go Fallback APIs"]
        C4["Web Session Pool (Google Flow)"]
    end

    A1 --> GW
    A2 --> GW
    A3 --> GW
    A4 --> GW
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
| `difflo serve` | `--addr 127.0.0.1:3426`<br>`--config <path>`<br>`--data-dir <dir>`<br>`--db <path>`<br>`--reclaim-interval 30s`<br>`--quota-sync-interval 5m` | 통합 HTTP 서버(REST, SSE, OpenAI, `POST /mcp`, `/console`)를 시작하며 백그라운드 리스 회수, 실시간 잔액 동기화, 쿠키 로테이션, 재시작 복구를 수행합니다. 비루프백 `--addr` 바인딩 시 `api_token` 또는 `DIFFLO_API_TOKEN`이 필수입니다. |
| `difflo mcp` | `--config <path>`<br>`--data-dir <dir>`<br>`--db <path>` | `stdio`(`stdin`/`stdout`)를 통해 MCP JSON-RPC 2.0 서버를 실행합니다. |
| `difflo auth` | `set-key` / `list` / `delete` / `libtv-login` / `kling-login` / `flow-login` | 암호화한 API 키를 관리하고(`--value-env` / `--stdin`), OAuth로 LibTV 또는 Kling(중국·글로벌)에 로그인하며, Google Flow 세션 쿠키를 가져오고 검증합니다. |
| `difflo doctor` | `--config <path>`<br>`--data-dir <dir>`<br>`--db <path>` | 런타임 준비 상태, 로드된 어댑터, 마스터 키 출처 및 계정 수를 진단합니다. |
| `difflo quota` | `--config <path>`<br>`--data-dir <dir>`<br>`--db <path>`<br>`--sync=true` | 실시간 잔액 조회 지원 프로바이더와 동기화하고 마스킹된 쿼터 스냅샷을 출력합니다. |
| `difflo version` | *(없음)* | 설치된 프로그램의 버전을 표시합니다. |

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

[`internal/gateway/`](internal/gateway/)에 구현된 엔드포인트입니다:

| 메서드 및 경로 | 설명 |
| :--- | :--- |
| `GET /healthz` | 서버 상태 및 버전 확인 (`200 OK`, Bearer 인증 제외). |
| `POST /v1/media/assets` | 매직 바이트·크기 검증과 함께 레퍼런스 이미지/비디오를 업로드·등록하고 `asset_id`를 반환. |
| `GET /v1/media/assets/{asset_id}` | 스테이징된 레퍼런스 미디어 또는 로컬 영속화된 생성 결과물 서빙. |
| `POST /v1/media/quote` | 크레딧 차감 없이 적격 계정의 기능 확인 및 비용 견적 순위 드라이런 실행. |
| `POST /v1/media/jobs` | 비동기 `image`, `video`, `audio` 작업 제출 (`202 Accepted`). `route_mode`, `allow_relax`, `reference_ids`, `Idempotency-Key` 지원. |
| `POST /v1/media/jobs/{job_id}/finalize` | 로컬 `480p` 드래프트 ID와 `{"confirm":true}`로 Kling 4.5 Preview `1080p` 유료 최종본 생성을 확정. |
| `GET /v1/media/jobs/{job_id}` | 정규화된 작업 단계, `0–100` 진행률, 프로바이더/계정 귀속 정보, 크레딧 정산 `accounting` 및 결과 `media_urls` 조회(재시작 후에도 영구 조회 가능). |
| `GET /v1/media/jobs/{job_id}/events` | `: keepalive` 하트비트가 포함된 실시간 `job.update` Server-Sent Events(`text/event-stream`) 스트리밍. |
| `POST /v1/media/jobs/{job_id}/cancel` | 진행 중인 작업을 취소하고 계정의 동시성 슬롯을 해제. |
| `POST /v1/images/generations` | OpenAI 호환 동기 이미지 생성 엔드포인트 (`size` 값을 정규화된 `aspect_ratio` 및 `resolution`으로 자동 매핑). |
| `GET /v1/providers/kling/tools`<br>`GET, POST /v1/providers/kling/elements`<br>`GET, PATCH, PUT, DELETE /v1/providers/kling/elements/{element_id}`<br>`GET /v1/providers/kling/motions`<br>`GET, POST /v1/providers/kling/voices`<br>`POST /v1/providers/kling/audio-edit` | 계정별 실시간 또는 60초 캐시된 `tools/list`와 OAuth 스코프(`generation.read` / `generation.create`)로 동적 게이팅되는 Kling 확장 제작 서브라우트(`audio-edit`는 `SubmitJournal`로 이중 차감 방지). |
| `POST /mcp` | JSON-RPC 2.0 및 SSE `notifications/progress`를 지원하는 Streamable HTTP MCP 엔드포인트. |
| `GET /console`<br>`/console/api/flow/*`<br>`/console/api/kling/*`<br>`GET /console/api/request-logs` | Flow 및 Kling 계정 관리(`flow_accounts.enc` / `kling_accounts.enc`), 웹 Kling OAuth 무중단 핫리로드, 통합 테스트 생성, 읽기 전용 Flow 캡차·쿠키 로테이션 상태, 통합 SQLite 요청 로그를 제공하는 로컬 웹 콘솔. |

> `api_token`(또는 `DIFFLO_API_TOKEN`)이 설정되었거나 `--addr`가 비루프백 주소에 바인딩된 경우, `GET /healthz`를 제외한 모든 엔드포인트에서 `Authorization: Bearer <token>`이 필요합니다.

#### 예제: 비동기 비디오 생성 작업 제출

```bash
curl -X POST 127.0.0.1:3426/v1/media/jobs \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: shot-001-v1" \
  -d '{
    "kind": "video",
    "model": "kling-video-v3_0_turbo",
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

[MCP 도구](internal/mcp/)는 REST와 동일한 작업 저장소, 스테이징 파이프라인, 멱등성 키를 공유합니다:

| MCP 도구 | 실행 모델 | 필수 인자 | 설명 |
| :--- | :--- | :--- | :--- |
| `generate_image` | 블로킹 대기 + `notifications/progress` | `prompt` | MCP 클라이언트 세션이 끊기지 않도록 진행률(`0–100`)을 실시간 스트리밍하면서 이미지를 동기 생성합니다. |
| `submit_video_job` | 비동기 즉시 반환 | `prompt`, `model` | 비디오 작업을 큐에 등록하고 즉시 `job_id`를 반환합니다. `kling-video-v4_5_preview`에서 `resolution=480p`를 지정하면 드래프트를 요청합니다. |
| `finalize_video_job` | 비동기 즉시 반환 | `job_id`, `confirm=true` | 적격 `480p` 드래프트를 원래 계정에서 `draft_to_final_video`를 통해 `1080p` 유료 최종본으로 업그레이드합니다. |
| `submit_audio_job` | 비동기 즉시 반환 | `prompt`, `model` | `text_to_audio` 권한이 있는 계정에서 `kling-audio-v1_0`(`fast` 또는 `pro` 모드) 오디오 생성을 요청합니다. |
| `get_media_job` | 즉시 상태 조회 | `job_id` | 정규화된 작업 단계, 진행률 퍼센트, `media_urls`, 크레딧 정산 `accounting`, 구조화된 오류 정보를 조회합니다. |
| `element_list`, `element_get`, `motion_library_list`, `voice_list` | 동기 읽기 | `id`(`element_get`); 선택적 `account_id`, `taskTraceId` | Kling 요소 라이브러리, 모션 라이브러리, 커스텀 보이스를 조회합니다(`generation.read` 및 계정 `tools/list` 지원 필요). |
| `element_create`, `element_update`, `element_delete`, `voice_create`, `audio_edit` | 동기 변경 / 영수증 기록 | `name`(`element_create`), `id`(`element_update` / `element_delete`); 도구별 스키마 | Kling 요소·보이스를 관리하거나 `SubmitJournal` 이중 차감 방지가 적용된 `audio_edit`를 실행합니다(`generation.create` 및 `tools/list` 지원 필요). |

중국(`https://klingai.com/mcp/plugin`)과 글로벌(`https://kling.ai/mcp/plugin`)의 신규 Kling 로그인은 각 리전의 `/mcp/plugin` 엔드포인트를 사용하며, 기존 `/mcp` 권한도 원래 엔드포인트에서 계속 유효합니다. Kling 4.5 Preview `480p` 드래프트의 `1080p` 유료 최종화와 양쪽 리전 생성·업로드·SSRF 방어 CDN 다운로드는 실기 검증이 완료되었으며, Audio 1.0(`text_to_audio`)과 확장 제작 도구는 계정별 `tools/list` 및 `who_am_i`로 동적 검증됩니다. 자세한 내용은 [Kling 공식 Remote MCP 가이드](docs/fixtures/kling/README.md)를 참고하세요.

Kling 작업은 [작업별 크레딧 정산 상태](docs/fixtures/kling/README.md#逐笔积分核算状态)를 `accounting.status`에 `official`, `estimated`, 또는 `pending_review`로 기록합니다(`pending_review`는 `amount` 생략). 게이트웨이 주소가 변경된 뒤에도 원래 작업을 다시 조회하면 현재 유효한 로컬 미디어 링크를 얻을 수 있습니다.

## 문서

- [아키텍처 명세서 (`docs/architecture.md`)](docs/architecture.md): 시스템 토폴로지, 통합 프로토콜 계약, 2단계 상태 머신, 섀도우 크레딧 원장 및 프로바이더 어댑터 매트릭스.
- [저장소 엔지니어링 규칙 (`AGENTS.md`)](AGENTS.md): 아키텍처 원칙(승인된 채널 경계, 이중 차감 방지, 시크릿 위생, 순수 결정론적 라우팅).
- [프로바이더 계약 픽스처 (`docs/fixtures/`)](docs/fixtures/): [Kling 공식 Remote MCP](docs/fixtures/kling/README.md), [Google Flow (`web_session`)](docs/fixtures/flow/README.md), [LibTV 공식 Remote MCP](docs/fixtures/libtv/README.md), [Dreamina 공식 CLI](docs/fixtures/dreamina/README.md)에 대한 검증된 연동 명세.
- [LLM 컨텍스트 인덱스 (`llms.txt`)](llms.txt): AI 코딩 어시스턴트와 검색 엔진을 위한 구조화된 프로젝트 색인.

## 기여 및 라이선스

### 기여하기 (Contributing)

Issue와 Pull Request를 언제나 환영합니다! 변경 사항을 제출하기 전에 [`AGENTS.md`](AGENTS.md)를 검토하고 다음 원칙을 준수해 주세요:

1. **공식 채널만 허용**: 브라우저 자동화, 쿠키 스크래핑 또는 비공개 웹 API 리버스 엔지니어링 코드를 추가하지 마세요.
2. **이중 차감 제로**: 모든 어댑터와 엔진 경로에서 `preparing`과 `committed`/`reconciling`의 경계를 엄격히 유지하세요.
3. **시크릿 보안**: 원본 OAuth 토큰, API 키 또는 자격 증명을 로그, 테스트, 오류 응답에 노출하지 마세요.
4. **테스트 검증**: `go test -v ./...`의 모든 테스트를 통과해야 하며 `internal/router`는 순수하고 결정론적으로 유지되어야 합니다.

### 라이선스 (License)

[MIT License](LICENSE)에 따라 배포됩니다.
