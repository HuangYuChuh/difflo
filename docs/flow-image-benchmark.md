# Google Flow Image Capability & Capacity Reference

This document summarizes the verified production image-generation capability envelope, output pixel dimensions, reference-image caching behavior, concurrency limits, and pool-sizing guidelines for Difflo's built-in Google Flow channel (`provider: flow`, `channel: web_session`).

---

## 1. Capability Envelope

| Dimension | Supported Range | Boundary & Routing Rules |
| --- | --- | --- |
| Models | `gemini-3.1-flash-image` (`1k`, `-2k`, `-4k`, `-8k`, plus orientation aliases) | Upstream `BELUGA` base generation (`1k`) paired with `SPrCad` (`2k`/`4k`) and `LcEY2c` + `as29s` (`8k`) upsampling |
| Aspect Ratios (12) | `1:1`, `3:4`, `4:3`, `9:16`, `16:9`, `2:3`, `3:2`, `4:5`, `5:4`, `21:9`, `1:4`, `4:1` | Unsupported ratios (such as `9:21`, `1:8`, `8:1`) are rejected at validation/quote boundaries with zero upstream or captcha calls |
| Resolutions & Tier Gates | `1k`, `2k` (`Free`+), `4k` (`Ult`+), `8k` (`Ultra` only) | Fails fast with `insufficient_tier` when no enabled account satisfies the required Flow tier |
| Output Count per Job | `n = 1..4` (`n` or `extra.image_count`) | Consumes 1 base generation captcha solve for up to 4 images; all `n` outputs upsample concurrently for `2k`/`4k` |
| Reference Images | `0..14` images (`jpeg`, `png`, `webp`) | `> 14` rejected offline (`invalid_parameter`); 6-way concurrent ordered upload backed by SQLite `(account_id, project_id, asset_sha256)` cache |
| Flow Credit Cost | `0` Flow credits for `Ult` and `Ultra` image jobs | `Ult`/`Ultra` image jobs reserve `0` and commit `0` in the shadow ledger (`Remaining == 0` accounts remain eligible for free image routing); video jobs retain credit checks |

---

## 2. Verified Output Pixel Matrix

Measured against live Google Flow (`Ult` tier, JPEG outputs):

| Aspect Ratio | `1K` Pixels | `2K` Pixels (Typical Size / Latency) | `4K` Pixels (Typical Size / Latency) |
| --- | --- | --- | --- |
| `1:1` | `1024×1024` | `2048×2048` (~2.0 MB / ~55s) | `4096×4096` (~7.2 MB / ~69s) |
| `3:4` | `896×1200` | `1792×2400` (~2.7 MB / ~62–66s) | `3456×4736` (~8.8 MB / ~77s) |
| `4:3` | `1200×896` | `2400×1792` (~2.1 MB / ~54s) | `4736×3456` (symmetric) |
| `9:16` | `768×1376` | `1536×2752` (~2.3 MB / ~53s) | `2944×5376` (~9.9 MB / ~58s) |
| `16:9` | `1376×768` | `2752×1536` (symmetric) | `5376×2944` (~11.2 MB / ~67s) |
| `2:3` | `848×1264` | `1696×2528` (~2.0 MB / ~50s) | `3328×4992` (~8.1 MB / ~64s) |
| `3:2` | `1264×848` | `2528×1696` (~2.8 MB / ~57s) | `4992×3328` (symmetric) |
| `21:9` | `1584×672` | `3168×1344` (~2.1 MB / ~62s) | `6272×2560` (~11.0 MB / ~67s) |

---

## 3. Multi-Reference & Multi-Image Latency Profile

| Workload | Resolution & Count | End-to-End Latency | Payload & Notes |
| --- | --- | --- | --- |
| 14 reference images (cold upload) | `2k` `3:4`, `n=1` | ~134.6s | 6-way concurrent reference upload (~68s) + generation & 2K upsampling (~66s) |
| 14 reference images (warm SQLite cache) | `1k` `3:4`, `n=1` | ~36.2s | 100% `flow_ref_media_cache` hit eliminates reference re-upload overhead |
| 6 reference images + multi-output | `4k` `2:3` or `21:9`, `n=2` | ~78–81s | ~14.9–15.3 MB total across 2 × 4K outputs |
| 6 reference images + quad-output | `2k` `3:4`, `n=4` | ~76.3s | ~10.1 MB total across 4 × `1792×2400` outputs |
| 0 reference images + quad-output | `4k` `1:1`, `n=4` | ~62.3s | ~34.7 MB total across 4 × `4096×4096` outputs (concurrent upsampling) |
| 14 reference images + quad-output | `2k` / `4k` `3:4`, `n=4` | ~129.6s (`2k`) / ~147.7s (`4k`) | Up to ~36.1 MB total across 4 × `3456×4736` outputs |

---

## 4. Concurrency, Steady-State Throughput & Fault Recovery

### Single `Ult` Account Measured Capacity

| Traffic Pattern | Concurrency | Completion Rate | Latency (p50 / max) | Effective Throughput |
| --- | --- | --- | --- | --- |
| `1K` single-wave burst | `16` concurrent | `16/16` (100%) | 37.1s / 46.2s | ~20.7 images/min |
| `1K` single-wave burst | `24` concurrent | `24/24` (100%) | 32.1s / 42.1s | ~34.2 images/min |
| `2K` single-wave burst | `16` concurrent | `16/16` (100%) | 62.1s / 79.3s | ~12.1 images/min |
| 6-ref `2K` designer burst | `10` concurrent | `10/10` (100%) | 139.9s / 182.7s | ~3.3 images/min |
| **`2K` continuous steady-state soak** | **`8` continuous workers** | **`22/23` (95.7%, 0 rate limits)** | **53.2–58.2s** (steady minutes) | **~7–8 `2K` images/min sustained** |

### Operational Guardrails & Self-Healing Behaviors
- **Upstream sliding-window throttle**: Google Flow enforces a per-account output-image sliding window (~24–43 generated images/min; `n=4` counts as 4 output images toward the window while saving 75% on base captcha solves). Exceeding this rate returns `PUBLIC_ERROR_USER_REQUESTS_THROTTLED`.
- **Timed cooldown + atomic single-probe recovery**: On `PUBLIC_ERROR_USER_REQUESTS_THROTTLED` or exhausted `PUBLIC_ERROR_UNUSUAL_ACTIVITY` captcha retries, the account enters a 90-second timed cooldown (`status: cooldown`, `enabled: true`) without incrementing permanent auto-disable counters. At cooldown expiry, the ledger atomically admits exactly 1 probe slot (`ActiveSlots == 0`); once the probe commits, full concurrency resumes automatically.
- **Recommended per-account setting**: Configure `image_concurrency: 16`–`20` for burst absorption and size steady-state pools around `7` `2K` images/min per `Ult` account.
- **Captcha fault isolation**: Third-party captcha provider outages (zero balance, invalid key, HTTP 404/5xx, network timeout) inflict zero health or failure penalties on Flow accounts.

---

## 5. Production Pool Sizing & Multi-Provider Captcha Setup

### Capacity Formula
- **Target `Ult` accounts** = `ceil(Peak_Sustained_2K_Images_Per_Min / 7) + 1` (includes `N+1` hot spare to absorb 90-second throttle cooldowns or session refreshes without caller impact).
- **Dedicated sessions**: Import each Flow account from a clean/incognito browser session that is closed after export so interactive browser tab refreshes do not rotate and invalidate the server's background `RotateCookies` chain (supporting both root `https://flow.google.com` and multi-account `https://flow.google.com/u/<n>` endpoints).

### Multi-Provider Captcha Pool Example (`difflo.json`)

```json
{
  "providers": {
    "flow": {
      "enabled": true,
      "cookie_rotate_interval": "30m",
      "captcha_strategy": "balanced",
      "captcha_pool": [
        {
          "name": "yescaptcha-main",
          "provider": "yescaptcha",
          "vault_key": "flow/captcha/yescaptcha",
          "weight": 2,
          "priority": 1,
          "enabled": true
        },
        {
          "name": "2captcha-backup",
          "provider": "2captcha",
          "vault_key": "flow/captcha/2captcha",
          "weight": 1,
          "priority": 2,
          "enabled": true
        }
      ]
    }
  }
}
```
