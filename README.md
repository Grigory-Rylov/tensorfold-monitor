# tensorfold-monitor

Decode-speed monitoring for TensorFold serving an EXL3 model over TP2.

TensorFold exposes no per-stream API and no web UI. The monitor reads what exists —
Prometheus metrics (`GET /metrics`) and the status JSON (`GET /`) — over plain
HTTP, nothing else.

Русская версия: [README-RUS.md](README-RUS.md).

## What it shows

| Card / chart | Source |
|---|---|
| `decode · now` | `live.decode_tokens_per_second` from `GET /` |
| `decode · 10 s` | Δ`generation_tokens_total` / Δt over `window_s` |
| `running / waiting` | `requests_running`, `requests_waiting` |
| `prefill · 10 s peak` | peak of `live.prefill_tokens_per_second` over `window_s` |
| `accepted drafts` | Δ`mtp_accepted_total` / Δ`mtp_drafted_total` |
| `KV cache · max rank` | max per-TP-rank occupancy: (live rows + kept rows) / part rows |
| `rank pair` | `pair_broken`, `pair_stalled` |

Charts: decode rate, prefill rate, rounds/s, accepted drafts, TTFT p50/p95
(histogram interpolation), running/waiting, KV per TP rank. Range switch 5 min / 1 h.

### Why two decode rates

TensorFold's counters (`generation_tokens_total`, `decode_rounds_total`) only
count **finished** requests: during a long stream they do not move, so a
counter-derived rate reads 0 while a request is running and spikes when it ends.
The live gauge is the honest "now" number; the window rate is the throughput of
completed work. Both are shown, side by side.

## Config (`config.yaml`)

```yaml
tf_url: http://<llm-host>:8888   # TensorFold base URL: metrics and status come from here
poll_period_s: 1.0               # scrape period, seconds
window_s: 10.0                   # window for counter-derived rates
bind: 0.0.0.0
port: 8899
db_path: monitor.db
samples_retention_days: 7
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
| `GET /api/now` | current snapshot: live gauges, derived rates, KV per rank, memory, pair |
| `GET /api/history?seconds=600&step=5` | bucketed series for charts |
| `GET /api/stream` | SSE `event: now` every `poll_period_s` |
| `GET /metrics` | monitor's own Prometheus metrics (`tfmon_*`) |
| `GET /health` | liveness |

Storage: SQLite WAL, `samples` at 1 Hz (7 days), pruned hourly.

## Dashboard style

The visual design comes from Qwen-Image 2.1 (ComfyUI) references in
`docs/style/`: near-black navy, glass panels with hairline borders, cyan/mint
line charts, amber warning chips, tabular monospace numerals, small caps labels.

## Layout

```
src/main.rs        entrypoint, config load, task spawn
src/config.rs      config.yaml
src/prom.rs        Prometheus text parser, histogram percentiles
src/app.rs         scraper, counter-delta rates, prefill window
src/db.rs          SQLite schema, history bucketing, retention
src/server.rs      axum routes, SSE, own metrics
src/dashboard.html embedded dashboard
samples/           research artifacts: metrics, status, logs, permutations
SPEC.md            measurements and design notes
```

`SPEC.md` and `samples/` are the measurements this implementation is built on.
`samples/` and `SPEC.md` also carry the host names, ports and container name of
the deployment they were taken from; the service itself reads none of that — it
takes every address from `config.yaml`.
