# tensorfold-monitor

Decode-speed monitoring for TensorFold serving an EXL3 model over TP2.

TensorFold exposes no per-stream API and no web UI. The monitor therefore reads
what exists — Prometheus metrics (`GET /metrics`) and the status JSON (`GET /`) —
and pairs the container log over SSH to get per-request numbers.

Русская версия: [README-RUS.md](README-RUS.md).

## What it shows

| Card / chart | Source |
|---|---|
| `decode · now` | `live.decode_tokens_per_second` from `GET /` |
| `decode · 10 s` | Δ`generation_tokens_total` / Δt over `window_s` |
| `prefill · 10 s peak` | peak of `live.prefill_tokens_per_second` over `window_s` |
| `running / waiting` | `requests_running`, `requests_waiting` |
| `tokens / round` | Δ`generation_tokens_total` / Δ`decode_rounds_total` |
| `accepted drafts` | Δ`mtp_accepted_total` / Δ`mtp_drafted_total` |
| `KV cache · max rank` | max per-TP-rank occupancy: (live rows + kept rows) / part rows |
| `GPU memory` | `memory.active`, `memory.peak` |
| `rank pair` | `pair_broken`, `pair_stalled` |

Charts: decode rate, prefill rate, rounds/s and tokens/round, accepted drafts, TTFT p50/p95
(histogram interpolation), running/waiting, KV per TP rank. Range switch 5 min / 1 h.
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

## Config (`config.yaml`)

```yaml
tf_url: http://<llm-host>:8888      # LLM service base URL — all gauges and counters come from here over HTTP
poll_period_s: 1.0                  # scrape period, seconds
window_s: 10.0                      # window for counter-derived rates
ssh_host: user@<llm-host>           # optional: host of the container, used ONLY for per-request tok/s
container: <container-name>         # container name on that host
log_tail: true                      # false: HTTP only, the requests table stays empty
bind: 0.0.0.0
port: 8899
db_path: monitor.db
samples_retention_days: 7
requests_retention_days: 30
```

Without `ssh_host` (or with `log_tail: false`) the monitor runs HTTP-only: every
card and chart still updates, the requests table shows what was stored earlier.

`ssh_host` is not a second data source for metrics. TensorFold exposes no
per-request API, so the only way to get tok/s, rounds and acceptance for an
individual request is to pair the `info: prompt cache: …` and
`[tensorfold] done …` lines in the container log. Everything else — decode rate,
queues, KV, TTFT, memory — comes from HTTP only. Set `log_tail: false` to run the
monitor without SSH; the cards and charts work unchanged, the requests table
stays empty.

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
`samples/` and `SPEC.md` also carry the host names, ports and container name of
the deployment they were taken from; the service itself reads none of that — it
takes every address from `config.yaml`.
