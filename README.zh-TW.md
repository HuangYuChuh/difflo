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

**Difflo** 是一款開源、可自架的 AI 圖像、影片與音訊生成閘道器，將多組官方創作訂閱管道、內建 Google Flow 工作階段池與隨用隨付（Pay-as-you-go）API 匯聚於統一的非同步 REST API、相容 OpenAI 生圖介面、本機多供應商管理主控台 `/console` 與雙模 Model Context Protocol (MCP) 服務之後。Difflo 以 Go 語言編譯為零 CGO 相依性的單一執行檔，透過雙階段工作狀態機防止逾時重試造成的重複扣點，並依點數到期緊迫度執行確定性智慧路由。

## 快速開始

### 方式一 · 下載預先編譯的執行檔

前往 [GitHub Releases](https://github.com/HuangYuChuh/difflo/releases/latest) 下載對應平台的壓縮檔（`darwin/arm64`、`darwin/amd64`、`windows/amd64`、`linux/amd64`、`linux/arm64`）。使用 `SHA256SUMS.txt` 核對檔案後解壓縮。首次安裝時，執行下列指令初始化並啟動服務。

```bash
./difflo init
./difflo doctor
./difflo serve
```

`difflo init` 會在 `~/.difflo/` 自動建立 `difflo.json` 與 `0600` 權限的 AES-256 `master.key`，後續執行將自動探索該設定目錄。

升級前請先停止服務，備份資料目錄（包含 `master.key`、`vault.enc`、`flow_accounts.enc`、`kling_accounts.enc`）與另存的 SQLite 資料庫（`difflo.db`），再替換執行檔並保留既有 `difflo.json`。如需在舊設定中新增 Google Flow 或可靈，可從 `difflo.example.json` 複製 `providers.flow` 或 `providers.kling`（範例帳號預設為停用），或直接於 `/console` 主控台管理 Flow 與可靈帳號。

### 方式二 · 從原始碼編譯

需 **Go 1.26.3+**（零 CGO 與外部執行期相依套件）：

```bash
git clone https://github.com/HuangYuChuh/difflo.git
cd difflo
go build -o difflo ./cmd/difflo
./difflo version
```

啟動整合式 HTTP 閘道器（同時提供 `REST` + `SSE` + `OpenAI` + `Streamable HTTP MCP`），並掛載 SQLite WAL 持久化儲存（同時承載影子點數帳本與防崩潰任務狀態）：

```bash
./difflo serve --addr 127.0.0.1:3426 --db ./difflo.db
```

在另一個終端機視窗驗證健康檢查端點：

```bash
curl -s 127.0.0.1:3426/healthz
```

或直接以本機 `stdio` 模式啟動 MCP Server，供 Claude Desktop、Cursor、Windsurf 或自訂程式開發／設計 Agent 串接：

```bash
./difflo mcp --db ./difflo.db
```

## 核心特色

- **多管道池化與可靈雙區生成**：即夢透過官方 `dreamina` CLI（`official_cli`）連線，LibTV 與[可靈](docs/fixtures/kling/README.md)透過官方 Remote MCP（`official_mcp`，OAuth 2.1 DCR + PKCE）連線，[Google Flow](docs/fixtures/flow/README.md) 透過內建 `web_session` 工作階段池接入，另支援隨用隨付的 OpenAI 相容 API（`official_api`）。可靈現同時支援中國站（`https://klingai.com/mcp/plugin`，預設直連）與海外站（`https://kling.ai/mcp/plugin`，預設遵循代理）生成並相容既有 `/mcp` 授權，內建顯式生成授權、連線期防 SSRF 動態 CDN 下載驗證、官方前置未扣點錯誤分級（`TASK.PointNotEnough`、`401`、`429`、`403`／權益攔截、`-32602` 快速失敗）、加密 `kling_accounts.enc` 免重啟熱載入與 60 秒 `who_am_i`/`tools/list` 快取。
- **Google Flow 工作階段池（`provider: flow`，`channel: web_session`）**：支援多帳號池、啟動與每 5 分鐘額度同步、訂閱等級路由（`Free`/`Plus`/`Ult`/`Ultra`，含 `Ult`/`Ultra` 圖像零點數記帳）、具即時狀態與遮罩稽核日誌的背景 Cookie 輪換、跟隨各帳號代理的四家驗證碼負載平衡與容錯移轉池（`yescaptcha`、`capsolver`、`captcha.run`、`2captcha`）、多圖輸出（`n` / `extra.image_count`）、最多 14 張參考圖上傳及 2K/4K/8K 升頻放大、影片生成（`omni-1.2-flash`、`omni-1.2-flash-extend`、`veo-3.1-lite`）與 `difflo auth flow-login`，契約樣本詳見 [`docs/fixtures/flow/README.md`](docs/fixtures/flow/README.md)。
- **多供應商本機 Web 主控台（`/console`）**：共用閘道器 Bearer 驗證，提供以 `flow_accounts.enc` 與 `kling_accounts.enc` 加密保存的 Flow 與可靈帳號管理（不改寫 `difflo.json`）、網頁觸發的可靈 OAuth 登入與免重啟熱生效、整合測試生成頁面（圖片、影片、可靈 4.5 Preview 草稿轉成片、音訊）、唯讀 Flow 驗證碼池與 Cookie 輪換狀態，以及整合 SQLite 請求日誌（`/console/api/request-logs`）。
- **可靈擴充創作工具**：提供 REST 子路由（`/v1/providers/kling/tools`、`/elements`、`/motions`、`/voices`、`/audio-edit`）及 9 項對應 MCP 工具（`element_list`、`element_get`、`element_create`、`element_update`、`element_delete`、`motion_library_list`、`voice_list`、`voice_create`、`audio_edit`），依各帳號即時或快取的 `tools/list` 動態控管。
- **防重複扣點雙階段狀態機與 SQLite 崩潰恢復**：嚴格區分可跨帳號重試的前置檢查與參考素材暫存階段（`preparing`，對上游零扣費影響），以及上游任務確認階段（`committed`，強制綁定 `(provider, account_id)`）。任務快照、`SubmitAttempted` 標記與上游回執 `UpstreamReceipt` 同步寫入 SQLite（`engine_jobs` 資料表）；重啟時 `Engine.Recover` 會自動於原帳號進行對帳恢復，不遺失結果、不重複扣點。
- **點數感知的確定性智慧路由**：純函式、零 I/O 的路由規劃器（`internal/router`）針對四種不同到期週期的點數桶（`daily_free`、`monthly_sub`、`relax_free`、`payg_cash`）內建四種調度策略：
  - `smart_burn` *（預設）*：優先消耗 24 小時內到期的 `daily_free` 每日免費額度，接著依到期緊迫度（`remaining / hours_until_reset`）消耗 `monthly_sub` 月租訂閱點數，再使用零扣點的離峰佇列 `relax_free`，最後才動用隨用隨付 `payg_cash`。
  - `smart_value`：適合批次背景任務，優先排入零成本離峰佇列 `relax_free` 與 `daily_free`，保留寶貴的月租點數與現金餘額。
  - `smart_fast`：依據 `(success_rate^2 * (60 / ewma_latency_sec)) / (1 + 0.25 * queue_depth)` 綜合評估成功率、EWMA 延遲與佇列深度，自動挑選回應最快的可用帳號。
  - `order`：嚴格依照管理者設定的帳號 `priority` 優先順序路由，並在異常時自動容錯移轉（Failover）。
- **媒體暫存、乾跑估價與本機持久化**：內容定址的 `internal/staging` 儲存支援參考素材上傳與魔數驗證（`POST /v1/media/assets`）、生成結果媒體本機持久化與讀取（`GET /v1/media/assets/{asset_id}`，含背景 GC 清理），以及無扣費能力／成本預估（`POST /v1/media/quote`）。
- **REST、SSE、相容 OpenAI 與雙模 MCP 統一介面**：單一服務同時涵蓋非同步媒體工作編排（`POST /v1/media/jobs` + 即時 SSE `/events`）、可直接套用現有 SDK 的 OpenAI 同步生圖相容端點（`POST /v1/images/generations`）、非本機監聽強制 Bearer 驗證，以及支援 `stdio` 與 Streamable HTTP（`POST /mcp`）的抗逾時 MCP Server。
- **影子點數帳本與並行熔斷保護**：內建記憶體 `MemoryLedger` 與純 Go 實作的 `SQLiteLedger`（WAL 模式），統一控管單一帳號並行插槽鎖定、EWMA 延遲健康指標、即時餘額同步、額度耗盡冷卻熔斷，以及半開（Half-open）單插槽探測恢復。
- **AES-256-GCM 加密憑證保險箱與統一遮罩**：靜態憑證皆以 `AES-256-GCM` 驗證加密存放（提供 `MemoryVault` 與 `0600` 權限原子寫入的 `FileVault`，搭配 12 位元組隨機 Nonce 與綁定鍵名的 AAD），結合 `SecretString` 記憶體清零與全倉統一的 `vault.Redact` 遮罩，確保金鑰與 Token 零外洩。

## 系統架構與運作原理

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

### 雙階段工作生命週期

| 階段 (`Phase`) | 計費影響 | 容錯移轉與逾時處理行為 |
| :--- | :--- | :--- |
| `queued` | 無 | 工作已受理，等待取得候選帳號與並行插槽。 |
| `preparing` | **零扣點** | 參數驗證與參考素材暫存預檢；若失敗會立即釋放插槽，並自動切換至下一組候選帳號重試。 |
| `committed` | **鎖定帳號** | 已取得上游回執／任務 ID，工作強制鎖定於 `(provider, account_id)`，絕不跨帳號重複送出。 |
| `running` | 鎖定帳號 | 於同一帳號執行親和輪詢（Affinity Polling），即時推送 `0–100` 進度。 |
| `reconciling` | 鎖定帳號 | 送出確認後若發生網路或 CLI 逾時，會向同一帳號查詢上游任務清單進行對帳，徹底避免重複扣款。 |
| `succeeded` / `failed` / `canceled` | 完成結算 | 終端狀態；釋放並行插槽，並於影子帳本完成點數扣減或退回結算。 |

## 安裝與使用指南

### 從原始碼測試與建置

```bash
# 執行完整單元測試與行程內端對端整合測試
go test -v ./...

# 編譯獨立單一執行檔
go build -o difflo ./cmd/difflo
```

### CLI 指令參考

所有子指令與旗標皆對應 [`cmd/difflo/main.go`](cmd/difflo/main.go) 實作：

| 指令 | 旗標選項 | 說明 |
| :--- | :--- | :--- |
| `difflo init` | `--data-dir <dir>`<br>`--force` | 於 `~/.difflo`（或 `--data-dir`）初始化 `difflo.json` 與 `0600` 權限的 AES-256 `master.key`。 |
| `difflo serve` | `--addr 127.0.0.1:3426`<br>`--config <path>`<br>`--data-dir <dir>`<br>`--db <path>`<br>`--reclaim-interval 30s`<br>`--quota-sync-interval 5m` | 啟動整合 HTTP 伺服器（REST、SSE、OpenAI、`POST /mcp`、`/console`），含背景租約回收、即時餘額同步、Cookie 輪換與重啟恢復。非本機監聽須設定 `api_token` 或 `DIFFLO_API_TOKEN`。 |
| `difflo mcp` | `--config <path>`<br>`--data-dir <dir>`<br>`--db <path>` | 透過標準輸入／輸出（`stdio`）執行 MCP JSON-RPC 2.0 伺服器。 |
| `difflo auth` | `set-key` / `list` / `delete` / `libtv-login` / `kling-login` / `flow-login` | 管理加密的 API 金鑰（`--value-env` / `--stdin`），透過 OAuth 登入 LibTV 或可靈（中國站與海外站），並匯入驗證 Google Flow 工作階段 Cookie。 |
| `difflo doctor` | `--config <path>`<br>`--data-dir <dir>`<br>`--db <path>` | 檢查執行期就緒狀態、已載入的 Adapter、主金鑰來源與帳號數量。 |
| `difflo quota` | `--config <path>`<br>`--data-dir <dir>`<br>`--db <path>`<br>`--sync=true` | 同步支援即時查詢的供應商餘額並輸出遮罩後的帳號額度快照。 |
| `difflo version` | *（無）* | 顯示已安裝的程式版本。 |

### MCP 用戶端設定（`stdio` 模式）

在您的 MCP 用戶端設定檔（例如 `claude_desktop_config.json` 或 `.cursor/mcp.json`）加入 Difflo：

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

當 `difflo serve` 執行時，支援 Streamable HTTP 的 MCP 用戶端亦可直接連線至 `127.0.0.1:3426/mcp`。

## API 與 MCP 介面總覽

### HTTP 端點

實作位於 [`internal/gateway/`](internal/gateway/)：

| 方法與路徑 | 說明 |
| :--- | :--- |
| `GET /healthz` | 服務健康狀態與版本檢查（回傳 `200 OK`，免 Bearer 驗證）。 |
| `POST /v1/media/assets` | 上傳或登錄參考圖片／影片並執行魔數與大小驗證，回傳 `asset_id`。 |
| `GET /v1/media/assets/{asset_id}` | 讀取已暫存參考素材或本機持久化後的生成結果媒體。 |
| `POST /v1/media/quote` | 無扣費乾跑路由評估，回傳符合條件的候選帳號與成本排序。 |
| `POST /v1/media/jobs` | 送出非同步 `image`、`video` 或 `audio` 生成工作（回傳 `202 Accepted`），支援 `route_mode`、`allow_relax`、`reference_ids` 與 `Idempotency-Key`。 |
| `POST /v1/media/jobs/{job_id}/finalize` | 以本機 `480p` 草稿編號與 `{"confirm":true}` 確認可靈 4.5 Preview `1080p` 成片，獨立計費。 |
| `GET /v1/media/jobs/{job_id}` | 查詢正規化工作階段、`0–100` 進度百分比、供應商／帳號歸屬、點數核算 `accounting` 及輸出 `media_urls`（重啟後仍可持久化查詢）。 |
| `GET /v1/media/jobs/{job_id}/events` | 串流接收即時 `job.update` Server-Sent Events（`text/event-stream`），內建 `: keepalive` 心跳保活。 |
| `POST /v1/media/jobs/{job_id}/cancel` | 取消執行中的工作並釋放該帳號的並行插槽。 |
| `POST /v1/images/generations` | 相容 OpenAI 的同步圖像生成端點（自動將 `size` 轉換對應為正規化 `aspect_ratio` 與 `resolution`）。 |
| `GET /v1/providers/kling/tools`<br>`GET, POST /v1/providers/kling/elements`<br>`GET, PATCH, PUT, DELETE /v1/providers/kling/elements/{element_id}`<br>`GET /v1/providers/kling/motions`<br>`GET, POST /v1/providers/kling/voices`<br>`POST /v1/providers/kling/audio-edit` | 可靈擴充創作子路由，依各帳號即時或 60 秒快取的 `tools/list` 與 OAuth 權限（`generation.read` / `generation.create`）動態控管，`audio-edit` 透過 `SubmitJournal` 防止重複扣點。 |
| `POST /mcp` | Streamable HTTP MCP 端點，支援 JSON-RPC 2.0 請求與 SSE `notifications/progress` 進度推播。 |
| `GET /console`<br>`/console/api/flow/*`<br>`/console/api/kling/*`<br>`GET /console/api/request-logs` | 多供應商本機 Web 主控台，提供 Flow 與可靈帳號管理（`flow_accounts.enc` / `kling_accounts.enc`）、網頁可靈 OAuth 免重啟熱生效、整合測試生成、唯讀 Flow 驗證碼池與 Cookie 輪換狀態，以及整合 SQLite 請求日誌。 |

> 設定 `api_token`（或 `DIFFLO_API_TOKEN`），或 `--addr` 監聽非本機迴路位址時，除 `GET /healthz` 外所有端點皆須攜帶 `Authorization: Bearer <token>`。

#### 範例：送出非同步影片生成工作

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

#### 範例：相容 OpenAI 的同步生圖請求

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

### MCP 工具（抗逾時拆分設計）

[MCP 工具](internal/mcp/)與 REST 共用相同的工作儲存、暫存管線與冪等鍵：

| MCP 工具名稱 | 執行模型 | 必填參數 | 用途說明 |
| :--- | :--- | :--- | :--- :---
| `generate_image` | 同步等待 + `notifications/progress` | `prompt` | 同步生成圖像，等待期間持續串流傳送 `0–100` 進度通知以維持 MCP 連線不中斷。 |
| `submit_video_job` | 非同步立即回傳 | `prompt`, `model` | 送出影片任務並立即回傳 `job_id`。可靈 4.5 Preview 指定 `resolution=480p` 可申請草稿。 |
| `finalize_video_job` | 非同步立即回傳 | `job_id`, `confirm=true` | 預覽後確認獨立計費，於原帳號將 `480p` 草稿透過 `draft_to_final_video` 升級為 `1080p` 成片。 |
| `submit_audio_job` | 非同步立即回傳 | `prompt`, `model` | 於已開放 `text_to_audio` 的帳號提交 `kling-audio-v1_0` 音訊生成（`mode` 可選 `fast` 或 `pro`）。 |
| `get_media_job` | 即時狀態查詢 | `job_id` | 輪詢工作階段、進度百分比、`media_urls`、點數核算 `accounting` 以及結構化錯誤資訊。 |
| `element_list`, `element_get`, `motion_library_list`, `voice_list` | 同步唯讀 | `id`（`element_get`）；可選 `account_id`、`taskTraceId` | 查詢可靈主體庫、動作庫與自訂音色（需 `generation.read` 且帳號 `tools/list` 已開放該工具）。 |
| `element_create`, `element_update`, `element_delete`, `voice_create`, `audio_edit` | 同步寫入／回執落盤 | `name`（`element_create`）、`id`（`element_update` / `element_delete`）；依各工具 Schema | 管理可靈主體與音色，或提交具 `SubmitJournal` 防雙扣保護的 `audio_edit`（需 `generation.create` 與 `tools/list` 可用性）。 |

中國站（`https://klingai.com/mcp/plugin`）與海外站（`https://kling.ai/mcp/plugin`）新登入皆採用區域 `/mcp/plugin` 端點，既有 `/mcp` 授權於原位址繼續有效。可靈 4.5 Preview `480p` 草稿轉 `1080p` 付費成片以及雙區生成、上傳與連線期防 SSRF CDN 下載均已完成實機驗證；Audio 1.0（`text_to_audio`）與擴充創作工具依各帳號即時或快取的 `tools/list` 與 `who_am_i` 動態控管。詳見[可靈官方 Remote MCP 說明](docs/fixtures/kling/README.md)。

[可靈逐筆點數核算](docs/fixtures/kling/README.md#逐笔积分核算状态)透過 `accounting.status` 標示 `official`、`estimated` 或 `pending_review`（待核對時省略 `amount`）。變更閘道器監聽位址後，重新查詢原任務即可取得目前有效的本機媒體連結。

## 文件索引

- [系統架構規格書 (`docs/architecture.md`)](docs/architecture.md)：系統拓樸、統一通訊協定契約、雙階段狀態機、影子點數帳本與供應商介面矩陣。
- [專案工程守則 (`AGENTS.md`)](AGENTS.md)：設計約束（受控管道邊界、防止重複扣點、機密憑證衛生與純函式確定性路由）。
- [供應商契約樣本 (`docs/fixtures/`)](docs/fixtures/)：涵蓋[可靈官方 Remote MCP](docs/fixtures/kling/README.md)、[Google Flow (`web_session`)](docs/fixtures/flow/README.md)、[LibTV 官方 Remote MCP](docs/fixtures/libtv/README.md) 與 [Dreamina（即夢）官方 CLI](docs/fixtures/dreamina/README.md) 的脫敏協定整合紀錄。
- [LLM 語意索引 (`llms.txt`)](llms.txt)：提供 AI 程式開發助手與搜尋引擎讀取的結構化專案索引。

## 參與貢獻與授權條款

### 參與貢獻

歡迎提交 Issue 與 Pull Request！送出修改前，請先詳閱 [`AGENTS.md`](AGENTS.md) 並確認符合下列規範：

1. **僅限官方管道**：不得引入瀏覽器自動化、Cookie 擷取或逆向破解的私有網頁 API。
2. **零重複扣點**：在所有 Adapter 與執行引擎路徑中，嚴格維持 `preparing` 與 `committed`/`reconciling` 的雙階段邊界。
3. **機密憑證防護**：切勿在日誌、測試或錯誤回應中輸出明文 OAuth Token、API Key 或敏感憑證。
4. **測試驗證**：確保 `go test -v ./...` 全數通過，且 `internal/router` 保持純粹、無 I/O 的確定性邏輯。

### 授權條款（License）

本專案採用 [MIT License](LICENSE) 授權釋出。
