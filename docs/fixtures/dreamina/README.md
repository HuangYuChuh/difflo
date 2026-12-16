# Dreamina / 即梦 Official CLI Fixtures

Captured from official `dreamina` CLI `v1.4.21` (build `89c725632a1b0eae7c75436a2690a4838f260261`).

## Key Adapter Findings
1. **Stdout vs Stderr separation**: `dreamina` prints structured JSON strictly to `stdout`, while emitting version/update advisories to `stderr` (e.g. `检测到本地文件版本文件缺失...`). The Go adapter must decode `stdout` only and never use `CombinedOutput()`.
2. **Auth & Multi-Account Sandbox**:
   - Uses OAuth Device Flow (`dreamina login --headless` + `dreamina login checklogin --device_code=<id> --poll=30`).
   - Stores credentials under `~/.dreamina_cli`.
   - On Windows, overriding only `USERPROFILE`/`HOME`/`XDG_CONFIG_HOME` does not isolate `.dreamina_cli` if `HOMEDRIVE`/`HOMEPATH` or OS profile lookup resolves the default user profile; multi-account isolation must verify `dreamina user_credit` `user_id` before executing tasks.
3. **Exact Billing & Reconciliation**:
   - `dreamina user_credit` returns live `total_credit` and `vip_level` for `Ledger` reconciliation.
   - `dreamina query_result --submit_id=<id> [--download_dir=<dir>]` returns `gen_status`, `result_json.images[].image_url`, `credit_count`, and `queue_info`.
   - `dreamina list_task --limit=20` returns saved tasks with `submit_id`, `gen_status`, and `commerce_info.credit_count` for timeout `Reconcile`.
4. **Strict Parameter Validation (`text2image`)**:
   - `--resolution_type` is required (`3.0/3.1`: `1k|2k`; `4.0..5.0`: `2k|4k`; `5.0Pro`: `1.5k|2k|4k`).
   - `--ratio` supports `21:9`, `16:9`, `3:2`, `4:3`, `1:1`, `3:4`, `2:3`, `9:16` (mutually exclusive with `--width`/`--height`).
   - `--poll 0` disables blocking CLI poll so Difflo's two-phase state machine owns polling and reconciliation.
