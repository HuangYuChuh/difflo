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

**Difflo** es una pasarela (gateway) de código abierto y autoalojada para la generación de imágenes y videos con IA que agrupa suscripciones creativas oficiales y APIs de pago por uso detrás de una interfaz unificada REST asíncrona, compatible con OpenAI y Model Context Protocol (MCP), diseñada para agentes de IA, estudios creativos y plataformas multimedia internas. Construida en Go como un binario único sin CGO, elimina los cobros duplicados de créditos mediante una máquina de estados de trabajos de dos fases y maximiza el retorno de las suscripciones con un enrutamiento inteligente, determinista y consciente de los créditos.

## Inicio Rápido

### Opción 1: Descargar Binario Precompilado (`v0.1.0`, Cero Dependencias)

Descarga el archivo sin CGO para tu plataforma (`darwin/arm64`, `darwin/amd64`, `windows/amd64`, `linux/amd64`, `linux/arm64`) desde [GitHub Releases (`v0.1.0`)](https://github.com/HuangYuChuh/difflo/releases/tag/v0.1.0), verifícalo con `SHA256SUMS.txt` e inicializa tu entorno local:

```bash
./difflo init
./difflo doctor
./difflo serve
```

`difflo init` crea automáticamente `~/.difflo/difflo.json` y una clave AES-256 `master.key` con permisos `0600`, que los comandos posteriores descubren automáticamente.

### Opción 2: Compilar desde el Código Fuente

Requiere **Go 1.26.3+** (sin CGO ni dependencias externas en tiempo de ejecución):

```bash
git clone https://github.com/HuangYuChuh/difflo.git
cd difflo
go build -o difflo ./cmd/difflo
./difflo version
```

Inicia la pasarela HTTP unificada (`REST` + `SSE` + `OpenAI` + `Streamable HTTP MCP`) con almacenamiento persistente en SQLite WAL (tanto para el libro mayor de créditos como para el estado de trabajos resistente a reinicios):

```bash
./difflo serve --addr 127.0.0.1:3426 --db ./difflo.db
```

Verifica el estado del servicio desde otra terminal:

```bash
curl -s 127.0.0.1:3426/healthz
```

O ejecuta Difflo directamente como servidor MCP local por `stdio` para agentes de programación y diseño (Claude Desktop, Cursor, Windsurf o hosts MCP personalizados):

```bash
./difflo mcp --db ./difflo.db
```

## Características Principales

- **Agrupación Exclusiva de Canales Oficiales (Cero Web Scraping)**: Se conecta estrictamente mediante servidores oficiales Remote HTTP MCP (`OAuth 2.1` con descubrimiento RFC 9728 + DCR + PKCE), herramientas CLI oficiales en entornos aislados por cuenta y APIs oficiales de respaldo de pago por uso. `v0.1.0` incluye adaptadores integrados para **Dreamina (CLI oficial de 即梦)**, **LibTV (Remote HTTP MCP oficial en `mcp.liblib.tv/mcp`)** y **APIs compatibles con OpenAI de pago por uso** (con `bypass_proxy` directo habilitado por defecto para endpoints domésticos); **Kling (可灵)** y **Vidu** están en la hoja de ruta.
- **Máquina de Estados de Dos Fases y Recuperación ante Caídas en SQLite**: Separa la validación previa reintentable (`preparing`, sin impacto de facturación) de la confirmación del trabajo en origen (`committed`, fijado estrictamente a `(provider, account_id)`). Las instantáneas de trabajos, `SubmitAttempted` y `UpstreamReceipt` se persisten en SQLite (`engine_jobs`); al reiniciar, `Engine.Recover` concilia automáticamente los trabajos en curso en su cuenta original sin cobros duplicados.
- **Enrutamiento Inteligente Determinista y Consciente de Créditos**: Un planificador puro y sin operaciones de E/S (`internal/router`) clasifica las cuentas en cuatro niveles de cubetas de créditos con caducidad (`daily_free`, `monthly_sub`, `relax_free`, `payg_cash`) mediante cuatro estrategias integradas:
  - `smart_burn` *(predeterminado)*: Consume primero los créditos diarios gratuitos que expiran en 24h (`daily_free`), luego los créditos mensuales (`monthly_sub`) ordenados por urgencia de consumo (`remaining / hours_until_reset`), después las colas lentas sin costo (`relax_free`) y finalmente el saldo de pago por uso (`payg_cash`).
  - `smart_value`: Prioriza las colas fuera de hora punta sin costo (`relax_free`) y las cuotas `daily_free` para trabajos por lotes antes de gastar `monthly_sub` o `payg_cash`.
  - `smart_fast`: Optimiza la velocidad de respuesta evaluando `(success_rate^2 * (60 / ewma_latency_sec)) / (1 + 0.25 * queue_depth)` entre las cubetas activas.
  - `order`: Aplica estrictamente el orden de prioridad (`priority`) definido por el operador con conmutación por error automática.
- **Staging Multimedia, Cotización Dry-Run y Persistencia Local**: El almacén direccionado por contenido (`internal/staging`) valida referencias por magic bytes (`POST /v1/media/assets`), sirve resultados generados persistidos (`GET /v1/media/assets/{asset_id}`) con limpieza GC en segundo plano y ofrece cotizaciones sin costo (`POST /v1/media/quote`).
- **Superficie Unificada REST, SSE, OpenAI y MCP de Modo Dual**: Expone orquestación asíncrona de trabajos (`POST /v1/media/jobs` + eventos SSE `/events`), un endpoint síncrono compatible con OpenAI (`POST /v1/images/generations`), autenticación Bearer obligatoria para direcciones no-loopback y servidor MCP tanto por `stdio` como por Streamable HTTP (`POST /mcp`).
- **Libro Mayor de Créditos en Sombra y Control de Concurrencia**: Incluye `MemoryLedger` y `SQLiteLedger` en modo WAL (100% Go puro) para gestionar bloqueos de ranuras, métricas EWMA, sincronización en vivo de cuotas, enfriamiento por cuota agotada y sondeos half-open.
- **Bóveda Cifrada con AES-256-GCM y Redacción Unificada de Secretos**: Cifra credenciales en reposo (`MemoryVault` y `FileVault` atómico `0600` con nonces GCM aleatorios de 12 bytes y AAD vinculado a la clave), limpia texto plano con `SecretString` y centraliza toda la redacción de logs, errores y respuestas en `vault.Redact`.

## Arquitectura y Funcionamiento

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

### Ciclo de Vida del Trabajo en Dos Fases

| Fase (`Phase`) | Impacto en Facturación | Comportamiento ante Fallos y Timeouts |
| :--- | :--- | :--- |
| `queued` | Ninguno | Trabajo aceptado a la espera de adquirir cuenta y ranura de concurrencia. |
| `preparing` | **Cero** | Validaciones previas y carga de referencias; los errores liberan la ranura y conmutan a la siguiente cuenta candidata. |
| `committed` | **Fijado a cuenta** | Recibo/ID de tarea emitido por el proveedor; el trabajo queda anclado a `(provider, account_id)` y nunca se reenvía a otra cuenta. |
| `running` | Fijado a cuenta | Sondeo con afinidad de cuenta y emisión de progreso en tiempo real (`0–100`). |
| `reconciling` | Fijado a cuenta | Se activa ante un timeout de red o CLI tras confirmar; consulta el historial del proveedor en la misma cuenta para evitar cobros dobles. |
| `succeeded` / `failed` / `canceled` | Liquidado | Estado terminal; se libera la ranura de concurrencia y se liquida el consumo en el libro mayor en sombra. |

## Instalación y Uso

### Compilación y Verificación desde el Código Fuente

```bash
# Ejecutar toda la suite de pruebas unitarias y de integración en proceso
go test -v ./...

# Compilar el binario independiente
go build -o difflo ./cmd/difflo
```

### Referencia de CLI

Todos los subcomandos y opciones están implementados en [`cmd/difflo/main.go`](cmd/difflo/main.go):

| Comando | Opciones | Descripción |
| :--- | :--- | :--- |
| `difflo init` | `--data-dir <dir>`<br>`--force` | Inicializa `difflo.json` y una clave AES-256 `master.key` (`0600`) en `~/.difflo` (o `--data-dir`). |
| `difflo serve` | `--addr 127.0.0.1:3426`<br>`--config <path>`<br>`--data-dir <dir>`<br>`--db <path>`<br>`--reclaim-interval 30s`<br>`--quota-sync-interval 5m` | Inicia el servidor HTTP unificado (REST, SSE, OpenAI, `POST /mcp`) con recuperación de trabajos, liberación de concesiones y sincronización de cuotas en segundo plano. Escuchar en direcciones no-loopback requiere `api_token` o `DIFFLO_API_TOKEN`. |
| `difflo mcp` | `--config <path>`<br>`--data-dir <dir>`<br>`--db <path>` | Ejecuta el servidor MCP JSON-RPC 2.0 sobre `stdio` (`stdin`/`stdout`). |
| `difflo auth` | `set-key` / `list` / `delete` / `libtv-login` | Gestiona claves API cifradas en la bóveda (`--value-env` / `--stdin`) e inicio de sesión OAuth 2.1 PKCE de LibTV. |
| `difflo doctor` | `--config <path>`<br>`--data-dir <dir>`<br>`--db <path>` | Inspecciona la disponibilidad del runtime, adaptadores cargados, origen de la clave maestra y cuentas configuradas. |
| `difflo quota` | `--config <path>`<br>`--data-dir <dir>`<br>`--db <path>`<br>`--sync=true` | Sincroniza saldos en vivo con proveedores compatibles y muestra una instantánea redactada de cuotas. |
| `difflo version` | *(ninguna)* | Imprime la versión actual compilada de Difflo (p. ej. `difflo 0.1.0`). |

### Configuración del Cliente MCP (`stdio`)

Añade Difflo al archivo de configuración de tu cliente MCP (por ejemplo, `claude_desktop_config.json` o `.cursor/mcp.json`):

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

También puedes conectar clientes MCP compatibles con Streamable HTTP directamente a `127.0.0.1:3426/mcp` mientras `difflo serve` esté en ejecución.

## Resumen de API y MCP

### Endpoints HTTP

Implementados en [`internal/gateway/server.go`](internal/gateway/server.go) e [`internal/gateway/openai.go`](internal/gateway/openai.go):

| Método y Ruta | Descripción |
| :--- | :--- |
| `GET /healthz` | Comprobación de salud y versión del servicio (`200 OK`, exento de autenticación Bearer). |
| `POST /v1/media/assets` | Sube o registra imágenes/videos de referencia con validación de magic bytes y tamaño; devuelve `asset_id`. |
| `GET /v1/media/assets/{asset_id}` | Sirve referencias en staging o archivos multimedia generados persistidos localmente. |
| `POST /v1/media/quote` | Ejecuta una verificación de capacidades y cotización ordenada entre cuentas elegibles sin descontar créditos. |
| `POST /v1/media/jobs` | Envía un trabajo asíncrono de `image` o `video` (`202 Accepted`). Admite `route_mode`, `allow_relax`, `reference_ids` e `Idempotency-Key`. |
| `GET /v1/media/jobs/{job_id}` | Obtiene la fase normalizada del trabajo, progreso `0–100`, atribución de proveedor/cuenta y `media_urls` (persistido entre reinicios). |
| `GET /v1/media/jobs/{job_id}/events` | Transmite eventos `job.update` mediante Server-Sent Events (`text/event-stream`) con latidos `: keepalive`. |
| `POST /v1/media/jobs/{job_id}/cancel` | Cancela un trabajo activo y libera la ranura de concurrencia de su cuenta. |
| `POST /v1/images/generations` | Endpoint síncrono de generación de imágenes compatible con OpenAI (`size` se traduce automáticamente a `aspect_ratio` y `resolution` normalizados). |
| `POST /mcp` | Endpoint Streamable HTTP MCP compatible con JSON-RPC 2.0 y notificaciones SSE `notifications/progress`. |

> Cuando `api_token` (o `DIFFLO_API_TOKEN`) está configurado, o si `--addr` escucha en una dirección no-loopback, todos los endpoints excepto `GET /healthz` requieren `Authorization: Bearer <token>`.

#### Ejemplo: Enviar un Trabajo Asíncrono de Video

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

#### Ejemplo: Generación Síncrona de Imagen Compatible con OpenAI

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

### Herramientas MCP (Diseño Anti-Timeout)

Implementadas en [`internal/mcp/tools.go`](internal/mcp/tools.go):

| Herramienta MCP | Modelo de Ejecución | Argumentos Requeridos | Propósito |
| :--- | :--- | :--- | :--- |
| `generate_image` | Bloqueante + `notifications/progress` | `prompt` | Genera imágenes de forma síncrona transmitiendo el progreso (`0–100`) para mantener vivas las sesiones del cliente MCP. |
| `submit_video_job` | Retorno asíncrono inmediato | `prompt`, `model` | Encola trabajos de video de 1 a 5 minutos y devuelve `job_id` al instante para evitar los timeouts habituales de 60 segundos en herramientas MCP. |
| `get_media_job` | Consulta instantánea de estado | `job_id` | Consulta la fase normalizada, porcentaje de progreso, `media_urls` y detalles estructurados de error con indicador de reintento. |

## Documentación

- [Especificación de Arquitectura (`docs/architecture.md`)](docs/architecture.md) — Topología del sistema, contratos de protocolo unificados, máquina de estados de dos fases, libro mayor en sombra y matriz de adaptadores.
- [Reglas del Repositorio (`AGENTS.md`)](AGENTS.md) — Restricciones arquitectónicas innegociables (cero web scraping, cero cobro doble, higiene de secretos y enrutamiento puro y determinista).
- [Contratos Oficiales de Proveedores (`docs/fixtures/`)](docs/fixtures/) — Notas verificadas de integración con origen para [LibTV Official Remote MCP](docs/fixtures/libtv/README.md) y [Dreamina Official CLI](docs/fixtures/dreamina/README.md).
- [Índice de Contexto para LLMs (`llms.txt`)](llms.txt) — Resumen estructurado legible por máquina para asistentes de código con IA y motores de búsqueda generativos.

## Contribución y Licencia

### Contribución

¡Los Issues y Pull Requests son bienvenidos! Antes de enviar cambios, revisa [`AGENTS.md`](AGENTS.md) y asegúrate de cumplir con lo siguiente:

1. **Solo canales oficiales**: Prohibido incorporar automatización de navegadores, extracción de cookies o ingeniería inversa de APIs web privadas.
2. **Cero cobros duplicados**: Preserva estrictamente la frontera entre `preparing` y `committed`/`reconciling` en todos los adaptadores y rutas del motor.
3. **Higiene de secretos**: Nunca expongas tokens OAuth sin cifrar, claves de API ni credenciales en logs, pruebas o respuestas de error.
4. **Verificación**: Todas las pruebas deben pasar con `go test -v ./...` y `internal/router` debe mantenerse puro y determinista.

### Licencia

Publicado bajo la licencia [MIT License](LICENSE).
