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

**Difflo** は、公式クリエイティブ AI サブスクリプション、内蔵 Google Flow セッションプール、および従量課金 API を束ね、統一された非同期 REST API、OpenAI 互換画像生成エンドポイント、マルチプロバイダ対応ローカル Web コンソール `/console`、デュアルモード Model Context Protocol (MCP) サーバーとして公開する、オープンソースかつセルフホスト型の AI 画像・動画・音声生成ゲートウェイです。Go 製の CGO フリーな単一バイナリとして動作し、二段階ジョブステートマシンによってタイムアウト時のクレジット二重消費を防ぎ、失効期限を考慮した決定論的スマートルーティングを実行します。

## クイックスタート

### 方法 1 · ビルド済みバイナリをダウンロードする

[GitHub Releases](https://github.com/HuangYuChuh/difflo/releases/latest) からお使いの環境（`darwin/arm64`、`darwin/amd64`、`windows/amd64`、`linux/amd64`、`linux/arm64`）に合うアーカイブをダウンロードします。`SHA256SUMS.txt` で検証してから展開してください。初回は次のコマンドで初期化して起動します。

```bash
./difflo init
./difflo doctor
./difflo serve
```

`difflo init` は `~/.difflo/difflo.json` と権限 `0600` の AES-256 `master.key` を自動生成し、以降のコマンドで設定を自動検出します。

アップグレードする場合は、Difflo を停止し、データディレクトリ（`master.key`、`vault.enc`、`flow_accounts.enc`、`kling_accounts.enc` を含む）および別保存の SQLite データベース（`difflo.db`）をバックアップしてから実行ファイルを置き換えます。既存の `difflo.json` はそのまま利用できます。既存設定に Google Flow または Kling を追加する場合は、`difflo.example.json` から `providers.flow` または `providers.kling` をコピーするか（サンプルアカウントは初期状態で無効）、`/console` から直接アカウントを管理してください。

### 方法 2 · ソースからビルド

**Go 1.26.3 以上**が必要です（CGO や外部ランタイムへの依存はゼロです）：

```bash
git clone https://github.com/HuangYuChuh/difflo.git
cd difflo
go build -o difflo ./cmd/difflo
./difflo version
```

永続化された SQLite WAL ストレージ（クレジット台帳とクラッシュ安全なジョブ状態の両方を保存）を指定して、統合 HTTP ゲートウェイ（`REST` + `SSE` + `OpenAI` + `Streamable HTTP MCP`）を起動します：

```bash
./difflo serve --addr 127.0.0.1:3426 --db ./difflo.db
```

別のターミナルからヘルスチェックエンドポイントを確認します：

```bash
curl -s 127.0.0.1:3426/healthz
```

または、コーディング／デザインエージェント（Claude Desktop、Cursor、Windsurf、カスタム MCP ホストなど）向けのローカル `stdio` MCP サーバーとして直接起動することもできます：

```bash
./difflo mcp --db ./difflo.db
```

## 主な機能

- **マルチチャネル統合と Kling 両リージョン生成**：**Dreamina** は公式 `dreamina` CLI（`official_cli`）、**LibTV** と [**Kling**](docs/fixtures/kling/README.md) は公式 Remote MCP（`official_mcp`、OAuth 2.1 DCR + PKCE）、[**Google Flow**](docs/fixtures/flow/README.md) は内蔵 `web_session` プール経由で接続し、従量課金の **OpenAI 互換 API**（`official_api`）もサポートします。Kling は既存の `/mcp` 認可を維持したまま、中国版（`https://klingai.com/mcp/plugin`、既定で直結）とグローバル版（`https://kling.ai/mcp/plugin`、既定でプロキシ準拠）の両リージョン生成に対応し、生成スコープの明示認可、接続時 SSRF 防御付き動的 CDN ダウンロード、課金前エラー分類（`TASK.PointNotEnough`、HTTP `401`、HTTP `429`、HTTP `403`／権限チェック、JSON-RPC `-32602` 即時失敗）、暗号化 `kling_accounts.enc` の無停止ホットリロード、60 秒間の `who_am_i`/`tools/list` キャッシュを備えています。
- **Google Flow セッションプール（`provider: flow`, `channel: web_session`）**：マルチアカウントプール、起動時および 5 分間隔のクォータ同期、ティア別ルーティング（`Free`、`Plus`、`Ult`、`Ultra`、および `Ult`/`Ultra` 画像のゼロクレジット計上）、リアルタイム状態とマスク済み監査ログを備えたバックグラウンド Cookie ローテーション、アカウントごとのプロキシに従う 4 プロバイダ対応 Captcha 負荷分散・フェイルオーバープール（`yescaptcha`、`capsolver`、`captcha.run`、`2captcha`）、複数枚出力（`n` / `extra.image_count`）・最大 14 枚の参照画像アップロード・2K/4K/8K アップサンプル対応の画像生成、動画生成（`omni-1.2-flash`、`omni-1.2-flash-extend`、`veo-3.1-lite`）、`difflo auth flow-login` を提供します（契約サンプルは [`docs/fixtures/flow/README.md`](docs/fixtures/flow/README.md) を参照）。
- **マルチプロバイダ対応ローカル Web コンソール（`/console`）**：Bearer 認証で保護されたブラウザ管理画面です。`difflo.json` を書き換えずに暗号化ストア（`flow_accounts.enc` および `kling_accounts.enc`）で Flow と Kling のアカウントを管理でき、Web からの Kling OAuth ログインと無停止ホットリロード、統合テスト生成ページ（画像・動画・Kling 4.5 Preview ドラフト本編化・音声）、読み取り専用の Flow Captcha プールおよび Cookie ローテーション状態表示、統合 SQLite リクエストログ（`/console/api/request-logs`）を提供します。
- **Kling 拡張制作ツール**：REST サブルート（`/v1/providers/kling/tools`、`/elements`、`/motions`、`/voices`、`/audio-edit`）および対応する 9 個の MCP ツール（`element_list`、`element_get`、`element_create`、`element_update`、`element_delete`、`motion_library_list`、`voice_list`、`voice_create`、`audio_edit`）を公開し、各アカウントの最新またはキャッシュ済み `tools/list` に基づき動的にゲート制御します。
- **二重課金を防ぐ二段階ステートマシンと SQLite クラッシュリカバリ**：アカウント間のフェイルオーバーが可能な事前検証・アセットステージング段階（`preparing`：上流課金ゼロ）と、上流タスク確定段階（`committed`：`(provider, account_id)` に厳密固定）を明確に分離します。ジョブスナップショット、`SubmitAttempted` フラグ、上流レシート `UpstreamReceipt` を SQLite（`engine_jobs`）へ永続化し、再起動時に `Engine.Recover` が元のアカウント上で自動的に照合リカバリを行うため、ジョブ消失や二重課金を防ぎます。
- **クレジット期限を考慮した決定論的スマートルーティング**：I/O を一切持たない純粋関数ルーター（`internal/router`）が、失効サイクルの異なる 4 種類のクレジットバケット（`daily_free`、`monthly_sub`、`relax_free`、`payg_cash`）を以下の 4 モードで最適にルーティングします：
  - `smart_burn` *（デフォルト）*：24 時間で失効する `daily_free` を最優先で消化し、次にリセットまでの消化緊急度（`remaining / hours_until_reset`）が高い `monthly_sub`、続いてゼロクレジットのオフピークキュー `relax_free`、最後に従量課金 `payg_cash` へフォールバックします。
  - `smart_value`：バッチ処理向けにゼロコストの `relax_free` と `daily_free` を優先し、`monthly_sub` や `payg_cash` の消費を温存します。
  - `smart_fast`：`(success_rate^2 * (60 / ewma_latency_sec)) / (1 + 0.25 * queue_depth)` のスコアに基づき、成功率と応答速度が最も優れたアカウントを選択します。
  - `order`：運用者が定義した `priority`（優先順位）に従って厳密にルーティングし、障害時のみ自動フェイルオーバーします。
- **メディアステージング・ドライラン見積もり・ローカル永続化**：コンテンツアドレス方式の `internal/staging` ストアにより、マジックバイト検証付き参照アセットアップロード（`POST /v1/media/assets`）、生成メディアのローカル永続化と配信（`GET /v1/media/assets/{asset_id}`、バックグラウンド GC 対応）、および無課金の能力・コスト見積もり（`POST /v1/media/quote`）を提供します。
- **REST・SSE・OpenAI 互換・デュアルモード MCP の統合インターフェース**：非同期ジョブ管理（`POST /v1/media/jobs` + リアルタイム SSE `/events`）、OpenAI 同期画像生成ラッパー（`POST /v1/images/generations`）、非ループバック待受時の必須 Bearer 認証、さらに `stdio` と Streamable HTTP（`POST /mcp`）両対応の MCP サーバーを単一プロセスで提供します。
- **シャドウクレジット台帳と同時実行制御**：インメモリの `MemoryLedger` と Pure Go 製 SQLite WAL ベースの `SQLiteLedger` を内蔵し、同時実行スロットロック、EWMA レイテンシ計測、リアルタイム残高同期、クールダウン遮断、ハーフオープン単一スロットプローブを管理します。
- **AES-256-GCM 暗号化ボールトと統一機密情報マスキング**：保存時の認証情報を `AES-256-GCM`（12 バイト乱数 Nonce + キー束縛 AAD）で暗号化し（`MemoryVault` および `0600` アトミック書込の `FileVault`）、`SecretString` ゼロクリアと全パッケージ統一の `vault.Redact` によりログ・エラー・API レスポンスからの漏洩を防ぎます。

## アーキテクチャと仕組み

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

### 二段階ジョブライフサイクル

| フェーズ (`Phase`) | 課金への影響 | エラー・タイムアウト時の挙動 |
| :--- | :--- | :--- |
| `queued` | なし | ジョブを受け付け、アカウントと同時実行スロットの確保を待機します。 |
| `preparing` | **ゼロ** | パラメータ検証および参照アセットのステージング。失敗時はスロットを解放し、次の候補アカウントへ自動フェイルオーバーします。 |
| `committed` | **アカウント固定** | 上流のタスク ID／レシート発行済み。`(provider, account_id)` に固定され、別アカウントへの再送信は一切行いません。 |
| `running` | アカウント固定 | 同一アカウントに対するポーリングとリアルタイム進捗（`0–100`）の配信を行います。 |
| `reconciling` | アカウント固定 | コミット後のネットワーク／CLI タイムアウト時に遷移し、同一アカウントの上流タスク履歴を照合して二重課金を防止します。 |
| `succeeded` / `failed` / `canceled` | 精算完了 | 終端フェーズ。同時実行スロットを解放し、シャドウ台帳のクレジット消費を確定またはロールバックします。 |

## インストールとデプロイ・使い方

### ソースからのビルドとテスト検証

```bash
# 全ユニットテストおよびインプロセス統合テストの実行
go test -v ./...

# スタンドアロンバイナリのビルド
go build -o difflo ./cmd/difflo
```

### CLI リファレンス

すべてのサブコマンドとフラグは [`cmd/difflo/main.go`](cmd/difflo/main.go) の実装に基づいています：

| コマンド | フラグ | 説明 |
| :--- | :--- | :--- |
| `difflo init` | `--data-dir <dir>`<br>`--force` | `~/.difflo`（または `--data-dir`）に `difflo.json` と権限 `0600` の AES-256 `master.key` を初期化します。 |
| `difflo serve` | `--addr 127.0.0.1:3426`<br>`--config <path>`<br>`--data-dir <dir>`<br>`--db <path>`<br>`--reclaim-interval 30s`<br>`--quota-sync-interval 5m` | REST、SSE、OpenAI、`POST /mcp`、`/console` を公開する統合 HTTP サーバーを起動し、リース回収・残高同期・Cookie ローテーション・再起動リカバリを実行します。非ループバック待受時は `api_token` または `DIFFLO_API_TOKEN` が必須です。 |
| `difflo mcp` | `--config <path>`<br>`--data-dir <dir>`<br>`--db <path>` | `stdio`（`stdin`/`stdout`）経由で MCP JSON-RPC 2.0 サーバーを起動します。 |
| `difflo auth` | `set-key` / `list` / `delete` / `libtv-login` / `kling-login` / `flow-login` | 暗号化した API キーを管理し（`--value-env` / `--stdin`）、OAuth で LibTV または Kling（中国版・グローバル版）にログインし、Google Flow のセッション Cookie をインポート・検証します。 |
| `difflo doctor` | `--config <path>`<br>`--data-dir <dir>`<br>`--db <path>` | ランタイム準備状態、読み込み済みアダプタ、マスターキー参照元、アカウント数を診断します。 |
| `difflo quota` | `--config <path>`<br>`--data-dir <dir>`<br>`--db <path>`<br>`--sync=true` | 対応プロバイダからリアルタイム残高を同期し、マスク済みのアカウントクォータ一覧を出力します。 |
| `difflo version` | *（なし）* | インストール済みのバージョンを表示します。 |

### MCP クライアント設定（`stdio`）

お使いの MCP クライアント設定ファイル（`claude_desktop_config.json` や `.cursor/mcp.json` など）に以下を追加します：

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

`difflo serve` の起動中は、Streamable HTTP 対応の MCP クライアントから `127.0.0.1:3426/mcp` へ直接接続することも可能です。

## API・MCP リファレンス

### HTTP エンドポイント

[`internal/gateway/`](internal/gateway/) で実装されているエンドポイント一覧：

| メソッドとパス | 説明 |
| :--- | :--- |
| `GET /healthz` | ヘルスチェックおよびバージョン確認（`200 OK`、Bearer 認証対象外）。 |
| `POST /v1/media/assets` | マジックバイト・サイズ検証付きで参照画像／動画をアップロード登録し、`asset_id` を返却。 |
| `GET /v1/media/assets/{asset_id}` | ステージング済み参照アセットまたはローカル永続化された生成メディアを配信。 |
| `POST /v1/media/quote` | クレジット消費なしで対応可否と候補アカウントのコスト見積もりをドライラン実行。 |
| `POST /v1/media/jobs` | 非同期の `image`、`video`、`audio` 生成ジョブを投入（`202 Accepted`）。`route_mode`、`allow_relax`、`reference_ids`、`Idempotency-Key` に対応。 |
| `POST /v1/media/jobs/{job_id}/finalize` | ローカルの `480p` ドラフト ID と `{"confirm":true}` で Kling 4.5 Preview の `1080p` 有料本編化を確定。 |
| `GET /v1/media/jobs/{job_id}` | 正規化されたジョブフェーズ、`0–100` の進捗率、プロバイダ／アカウント情報、クレジット精算 `accounting`、出力 `media_urls` を取得（再起動後も永続照会可能）。 |
| `GET /v1/media/jobs/{job_id}/events` | `: keepalive` ハートビート付きで `job.update` Server-Sent Events（`text/event-stream`）をリアルタイム配信。 |
| `POST /v1/media/jobs/{job_id}/cancel` | 実行中のジョブをキャンセルし、アカウントの同時実行スロットを解放。 |
| `POST /v1/images/generations` | OpenAI 互換の同期画像生成エンドポイント（`size` から正規化された `aspect_ratio` と `resolution` へ自動変換）。 |
| `GET /v1/providers/kling/tools`<br>`GET, POST /v1/providers/kling/elements`<br>`GET, PATCH, PUT, DELETE /v1/providers/kling/elements/{element_id}`<br>`GET /v1/providers/kling/motions`<br>`GET, POST /v1/providers/kling/voices`<br>`POST /v1/providers/kling/audio-edit` | アカウントごとの最新または 60 秒キャッシュ済み `tools/list` と OAuth スコープ（`generation.read` / `generation.create`）で動的ゲート制御される Kling 拡張制作サブルート（`audio-edit` は `SubmitJournal` で二重課金を防止）。 |
| `POST /mcp` | JSON-RPC 2.0 および SSE `notifications/progress` ストリーミングに対応した Streamable HTTP MCP エンドポイント。 |
| `GET /console`<br>`/console/api/flow/*`<br>`/console/api/kling/*`<br>`GET /console/api/request-logs` | Flow および Kling のアカウント管理（`flow_accounts.enc` / `kling_accounts.enc`）、Web Kling OAuth ホットリロード、統合テスト生成、読み取り専用の Flow Captcha・Cookie ローテーション状態表示、統合 SQLite リクエストログを提供するローカル Web コンソール。 |

> `api_token`（または `DIFFLO_API_TOKEN`）設定時、あるいは `--addr` が非ループバックアドレスの場合は、`GET /healthz` 以外の全エンドポイントで `Authorization: Bearer <token>` が必須になります。

#### リクエスト例：非同期動画生成ジョブの投入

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

#### リクエスト例：OpenAI 互換の同期画像生成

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

### MCP ツール（タイムアウト回避設計）

[MCP ツール](internal/mcp/)は REST と同じジョブストア、ステージングパイプライン、冪等キーを共有します：

| MCP ツール名 | 実行モデル | 必須引数 | 用途 |
| :--- | :--- | :--- | :--- |
| `generate_image` | 同期完了待機 + `notifications/progress` | `prompt` | 進捗通知（`0–100`）をストリーミング送信して MCP セッションを維持しながら、画像を同期生成します。 |
| `submit_video_job` | 非同期即時返却 | `prompt`, `model` | 動画生成ジョブを登録し直ちに `job_id` を返します。`kling-video-v4_5_preview` で `resolution=480p` を指定するとドラフトを作成します。 |
| `finalize_video_job` | 非同期即時返却 | `job_id`, `confirm=true` | 対象の `480p` ドラフトを元のアカウントで `draft_to_final_video` により `1080p` 本編へ有料アップグレードします。 |
| `submit_audio_job` | 非同期即時返却 | `prompt`, `model` | `text_to_audio` 権限を持つアカウントで `kling-audio-v1_0`（`fast` または `pro` モード）の音声生成ジョブを投入します。 |
| `get_media_job` | 即時ステータス照会 | `job_id` | 正規化フェーズ、進捗率、`media_urls`、クレジット精算 `accounting`、および構造化エラー情報を取得します。 |
| `element_list`, `element_get`, `motion_library_list`, `voice_list` | 同期読み取り | `id`（`element_get`）、任意で `account_id`・`taskTraceId` | Kling の要素ライブラリ、モーションライブラリ、カスタムボイスを照会します（`generation.read` と `tools/list` の対応が必要）。 |
| `element_create`, `element_update`, `element_delete`, `voice_create`, `audio_edit` | 同期更新／レシート記録 | `name`（`element_create`）、`id`（`element_update` / `element_delete`）、各ツールのスキーマ | Kling 要素やボイスの管理、および `SubmitJournal` 二重課金防止付きの `audio_edit` を実行します（`generation.create` と `tools/list` の対応が必要）。 |

Kling の新規ログインは中国版（`https://klingai.com/mcp/plugin`）とグローバル版（`https://kling.ai/mcp/plugin`）それぞれの `/mcp/plugin` エンドポイントを使用し、既存の `/mcp` 認可も元のエンドポイントで継続利用できます。Kling 4.5 Preview の `480p` ドラフトから `1080p` 本編への有料確定、および両リージョンでの生成・アップロード・SSRF 防御付き CDN ダウンロードは実機検証済みです。Audio 1.0（`text_to_audio`）と拡張制作ツールは各アカウントの `tools/list` と `who_am_i` に基づいて動的に判定されます。詳細は [Kling 公式 Remote MCP ガイド](docs/fixtures/kling/README.md) を参照してください。

Kling のジョブは[ジョブ単位のクレジット精算状態](docs/fixtures/kling/README.md#逐笔积分核算状态)を `accounting.status` に `official`、`estimated`、または `pending_review` として記録します（`pending_review` では `amount` を省略）。ゲートウェイの待受アドレス変更後も、元のジョブを再照会すると現在のローカル配信リンクを取得できます。

## ドキュメント

- [アーキテクチャ仕様書 (`docs/architecture.md`)](docs/architecture.md)：システムトポロジー、統一プロトコル契約、二段階ステートマシン、シャドウクレジット台帳、プロバイダアダプタ設計。
- [リポジトリ規約 (`AGENTS.md`)](AGENTS.md)：設計制約（承認済みチャネル境界、二重課金防止、機密情報保護、純粋関数ルーティング）。
- [プロバイダ契約フィクスチャ (`docs/fixtures/`)](docs/fixtures/)：[Kling 公式 Remote MCP](docs/fixtures/kling/README.md)、[Google Flow (`web_session`)](docs/fixtures/flow/README.md)、[LibTV 公式 Remote MCP](docs/fixtures/libtv/README.md)、および [Dreamina 公式 CLI](docs/fixtures/dreamina/README.md) のプロトコル検証記録。
- [LLM コンテキストインデックス (`llms.txt`)](llms.txt)：AI コーディングアシスタントおよび検索エンジン向けの構造化プロジェクト索引。

## コントリビューションとライセンス

### コントリビューション

Issue や Pull Request を歓迎します！変更を提案する前に [`AGENTS.md`](AGENTS.md) を確認し、以下の原則を守ってください：

1. **公式チャネル限定**：ブラウザ自動操作、Cookie スクレイピング、非公開 Web API のリバースエンジニアリングを含めないこと。
2. **二重課金の防止**：すべてのアダプタおよびエンジン経路で `preparing` と `committed`/`reconciling` の境界を維持すること。
3. **機密情報の保護**：生の OAuth トークン、API キー、認証情報をログ、テスト、エラーレスポンスに出力しないこと。
4. **テスト検証**：`go test -v ./...` がすべてパスし、`internal/router` が I/O を持たない決定論的な実装のままであること。

### ライセンス

[MIT License](LICENSE) の下で公開されています。
