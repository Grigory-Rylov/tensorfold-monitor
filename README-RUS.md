# tensorfold-monitor

Мониторинг скорости декода TensorFold, обслуживающего модель EXL3 в TP2.

У TensorFold нет ни API со списком потоков, ни веб-интерфейса. Монитор берёт то,
что есть — Prometheus-метрики (`GET /metrics`) и JSON статуса (`GET /`), только по
HTTP.

English version: [README.md](README.md).

![дашборд](mon-screen.jpg)

## Что показывает

| Поле в интерфейсе | Что это |
|---|---|
| `decode · now` — decode tok/s, сейчас | `live.decode_tokens_per_second` из `GET /`: суммарная скорость декода по всем живым стримам прямо сейчас |
| `running / waiting` — в работе / в очереди | `requests_running` — запросы в prefill или декоде; `requests_waiting` — стоят в очереди за свободным слотом |
| `prefill · 10 s peak` — prefill tok/s, пик за 10 с | пик `live.prefill_tokens_per_second` за окно. Гейдж ненулевой только пока идёт prompt pass, поэтому одиночный скрейп чаще всего даёт 0 |
| `accepted drafts` — принято черновых | Δ`mtp_accepted_total` / Δ`mtp_drafted_total`: доля спекулятивных токенов, которую проверка оставила |
| `KV cache · max rank` — KV-кэш, максимум по рангу | (живые строки + сохранённые строки) / строки парта, максимум по рангам TP: один парт = один ранг |
| `rank pair` — пара рангов | `pair_broken`, `pair_stalled`: здоровье связки двух рангов TP2 |

Графики: скорость декода, скорость prefill, раунды/с, доля
принятых черновых, TTFT p50/p95 (интерполяция по гистограмме), запросы
в работе/очереди, KV по рангам TP. Переключатель окна 5 мин / 1 ч.

## Конфиг (`config.yaml`)

```yaml
tf_url: http://<llm-host>:8888   # адрес TensorFold: метрики и статус идут отсюда
poll_period_s: 1.0               # период опроса, секунды
window_s: 10.0                   # окно для скоростей по счётчикам
bind: 0.0.0.0
port: 8899
db_path: monitor.db
samples_retention_days: 7
```

## Запуск

```bash
cargo build --release
./target/release/tensorfold-monitor --config config.yaml
```

Автозагрузка (user-юнит, root не нужен):

```bash
systemctl --user enable --now tensorfold-monitor
journalctl --user -u tensorfold-monitor -f
```

## API

| Путь | Ответ |
|---|---|
| `GET /` | дашборд (встроенный, без CDN) |
| `GET /api/now` | текущий снимок: live-гейджи, производные скорости, KV по рангам, память, пара |
| `GET /api/history?seconds=600&step=5` | серии точек для графиков |
| `GET /api/stream` | SSE `event: now` каждые `poll_period_s` |
| `GET /metrics` | собственные метрики монитора в Prometheus-формате (`tfmon_*`) |
| `GET /health` | живость |

Хранение: SQLite WAL, `samples` с частотой 1 Гц (7 дней), чистка раз в час.

## Стиль дашборда

Визуальный стиль взят из референсов Qwen-Image 2.1 (ComfyUI) в `docs/style/`:
тёмно-синий почти чёрный фон, стеклянные панели с тонкими границами, cyan/mint
линии графиков, янтарные чипы предупреждений, крупные табличные моноширинные
цифры, мелкие капсовые подписи.

## Структура

```
src/main.rs        точка входа, конфиг, запуск задач
src/config.rs      config.yaml
src/prom.rs        парсер Prometheus-текста, перцентили гистограмм
src/app.rs         скрейпер, скорости по дельтам счётчиков, окно prefill
src/db.rs          схема SQLite, бакетирование истории, ретеншн
src/server.rs      маршруты axum, SSE, свои метрики
src/dashboard.html встроенный дашборд
samples/           артефакты исследования: метрики, статус, логи, перестановки пулов
SPEC.md            замеры и заметки по дизайну
```

`SPEC.md` и `samples/` — замеры, на которых построена реализация. В них
встречаются имена хостов, порты и имя контейнера того стенда, с которого сняты
замеры; сам сервис ничего из этого не читает — все адреса берутся из
`config.yaml`.
