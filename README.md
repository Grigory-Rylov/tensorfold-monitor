# tensorfold-monitor

Decode-speed monitoring for [TensorFold](https://github.com/) serving
`DeepSeek-V4.1-Flash-1017` (EXL3, TP2) on `192.168.1.213:8888`.

TensorFold exposes no per-stream API and no web UI. The monitor therefore reads
what exists — Prometheus metrics (`GET /metrics`) and the status JSON (`GET /`) —
and pairs the container log over SSH to get per-request numbers.

Русская версия: [README-RUS.md](README-RUS.md).

## What it shows

| Card | Source |
|---|---|
| decode tok/s, now | `live.decode_tokens_per_second` from `GET /` |
| decode tok/s, last 10 s | Δ`generation_tokens_total` / Δt over `window_s` |
| running / waiting | `requests_running`, `requests_waiting` |
| tokens per round | Δ`generation_tokens_total` / Δ`decode_rounds_total` |
| accepted drafts | Δ`mtp_accepted_total` / Δ`mtp_drafted_total` |
| KV max | max of `kv_cache_usage_ratio{pool=…}` |
| GPU memory | `memory.active`, `memory.peak` |
| rank pair | `pair_broken`, `pair_stalled` |

Charts: decode rate, rounds/s and tokens/round, acceptance, TTFT p50/p95
(histogram interpolation), running/waiting, KV per pool. Range switch 5 min / 1 h.
The table lists finished requests with per-request tok/s, rounds, acceptance and
finish reason, parsed from `docker logs -t`.

### Why two decode rates

TensorFold's counters (`generation_tokens_total`, `decode_rounds_total`) only
count **finished** requests: during a long stream they do not move, so a
counter-derived rate reads 0 while a request is running and spikes when it ends.
The live gauge is the honest "now" number; the window rate is the throughput of
completed work. Both are shown, side by side.

### Per-request tok/s

`info: prompt cache: N tokens …` is printed when a request is accepted,
`[tensorfold] done chatcmpl-… prompt=N tokens=T …` when it finishes. Duration is
`done_ts − prompt_cache_ts`, rate is `tokens / duration` (includes prefill, same
convention as TensorFold's own `tensorfold.tokens_per_second` in the final chunk).
The `info:` lines go to stderr and `done` to stdout, so both streams are merged.

## Load on the LLM host

Measured on 2026-12-12 against the live server (20 cores, decode at ~270 % CPU):

| Request | Payload | Server time | Rate at 1 Hz |
|---|---|---|---|
| `GET /metrics` | 40.5 KB | 11–16 ms (first 40 ms) | 40.5 KB/s |
| `GET /` | 4.4 KB | 3–6 ms | 4.4 KB/s |

Per second: ~45 KB/s, ~15 ms of one core ≈ **1.5 % of one core** (0.075 % of the
20-core host) and 0.04 % of a 1 Gbit LAN link. Per day: ~3.9 GB on the LAN.

The log tail is one persistent SSH connection running `docker logs -f`; it costs
nothing beyond the log write that the container already does. Polling is
configurable — `poll_period_s: 5` cuts all of the above by 5×, and the derived
rates stay usable down to ~2 s.

## Config (`config.yaml`)

```yaml
tf_url: http://192.168.1.213:8888   # LLM service base URL
poll_period_s: 1.0                  # scrape period, seconds
window_s: 10.0                      # window for counter-derived rates
ssh_host: g@192.168.1.213           # host that runs the container
container: dsv41-1017-exl3-tf
log_tail: true                      # false to run without SSH
bind: 0.0.0.0
port: 8899
db_path: monitor.db
samples_retention_days: 7
requests_retention_days: 30
```

## Run

```bash
cargo build --release
./target/release/tensorfold-monitor --config config.yaml
```

Autostart (user unit, no root needed):

```bash
systemctl --user enable --now tensorfold-monitor
journalctl --user -u tensorfold-monitor -f
```

## API

| Path | Answer |
|---|---|
| `GET /` | dashboard (embedded, no CDN) |
| `GET /api/now` | current snapshot: live gauges, derived rates, KV, memory, pair, log state, last requests |
| `GET /api/history?seconds=600&step=5` | bucketed series for charts |
| `GET /api/requests?limit=50` | finished requests from the log |
| `GET /api/stream` | SSE `event: now` every `poll_period_s` |
| `GET /metrics` | monitor's own Prometheus metrics (`tfmon_*`) |
| `GET /health` | liveness |

Storage: SQLite WAL, `samples` at 1 Hz (7 days), `requests` (30 days), pruned hourly.

## Dashboard style

The visual design comes from Qwen-Image 2.1 (ComfyUI) references in
`docs/style/`: near-black navy, glass panels with hairline borders, cyan/mint
line charts, amber warning chips, tabular monospace numerals, small caps labels.

## Layout

```
src/main.rs        entrypoint, config load, task spawn
src/config.rs      config.yaml
src/prom.rs        Prometheus text parser, histogram percentiles
src/app.rs         scraper, counter-delta rates, SSH log tailer
src/db.rs          SQLite schema, history bucketing, retention
src/server.rs      axum routes, SSE, own metrics
src/dashboard.html embedded dashboard
monitor.py         stdlib prototype of the same logic (reference)
samples/           research artifacts: metrics, status, logs, permutations
SPEC.md            measurements and design notes
```

`SPEC.md` and `samples/` are the measurements this implementation is built on.
