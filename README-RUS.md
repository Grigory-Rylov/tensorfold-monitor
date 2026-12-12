# tensorfold-monitor

Мониторинг скорости декода TensorFold (`192.168.1.213:8888`), обслуживающего
`DeepSeek-V4.1-Flash-1017` (EXL3, TP2).

У TensorFold нет ни API со списком потоков, ни веб-интерфейса. Монитор берёт то,
что есть — Prometheus-метрики (`GET /metrics`) и JSON статуса (`GET /`) — и
дополнительно читает лог контейнера по SSH, чтобы получить цифры по каждому
запросу.

English version: [README.md](README.md).

## Что показывает

| Карточка | Источник |
|---|---|
| decode tok/s, сейчас | `live.decode_tokens_per_second` из `GET /` |
| decode tok/s, за 10 с | Δ`generation_tokens_total` / Δt за `window_s` |
| в работе / в очереди | `requests_running`, `requests_waiting` |
| токенов за раунд | Δ`generation_tokens_total` / Δ`decode_rounds_total` |
| принято черновых | Δ`mtp_accepted_total` / Δ`mtp_drafted_total` |
| KV-кэш, максимум | максимум `kv_cache_usage_ratio{pool=…}` |
| память GPU | `memory.active`, `memory.peak` |
| пара рангов | `pair_broken`, `pair_stalled` |

Графики: скорость декода, раунды/с и токены за раунд, доля принятых черновых,
TTFT p50/p95 (интерполяция по гистограмме), запросы в работе/очереди, KV по
пулам. Переключатель окна 5 мин / 1 ч. Таблица — завершённые запросы с tok/s,
раундами, acceptance и причиной финиша из `docker logs -t`.

### Почему две скорости декода

Счётчики TensorFold (`generation_tokens_total`, `decode_rounds_total`) считают
только **завершённые** запросы: пока стрим идёт, они не растут. Поэтому
скорость по дельте счётчиков показывает 0 во время запроса и всплеск в момент
его конца. Живой гейдж — честное «сейчас», оконная скорость — пропускная
способность завершённой работы. Показываются обе.

### tok/s по каждому запросу

`info: prompt cache: N tokens …` печатается при приёме запроса,
`[tensorfold] done chatcmpl-… prompt=N tokens=T …` — при завершении.
Длительность = `done_ts − prompt_cache_ts`, скорость = `tokens / duration`
(включая prefill — та же конвенция, что у собственного
`tensorfold.tokens_per_second` в финальном чанке). Строки `info:` идут в stderr,
`done` — в stdout, поэтому оба потока сливаются.

## Нагрузка на сервер LLM

Замерено 2026-12-12 на живом сервере (20 ядер, декод ~270 % CPU):

| Запрос | Объём | Время на сервере | При опросе 1 Гц |
|---|---|---|---|
| `GET /metrics` | 40.5 КБ | 11–16 мс (первый 40 мс) | 40.5 КБ/с |
| `GET /` | 4.4 КБ | 3–6 мс | 4.4 КБ/с |

Итого ~45 КБ/с и ~15 мс одного ядра — **≈1.5 % одного ядра** (0.075 % от 20
ядер) и 0.04 % от гигабитного линка. За сутки ~3.9 ГБ по локальной сети.

Хвост лога — одно постоянное SSH-соединение с `docker logs -f`; оно не создаёт
нагрузки сверх записи лога, которую контейнер и так делает. Период настраивается:
`poll_period_s: 5` уменьшает всё перечисленное в 5 раз, производные скорости
остаются осмысленными примерно до 2 с.

## Конфиг (`config.yaml`)

```yaml
tf_url: http://192.168.1.213:8888   # адрес LLM-сервиса
poll_period_s: 1.0                  # период опроса, секунды
window_s: 10.0                      # окно для скоростей по счётчикам
ssh_host: g@192.168.1.213           # хост с контейнером
container: dsv41-1017-exl3-tf
log_tail: true                      # false — работать без SSH
bind: 0.0.0.0
port: 8899
db_path: monitor.db
samples_retention_days: 7
requests_retention_days: 30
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
| `GET /api/now` | текущий снимок: live-гейджи, производные скорости, KV, память, пара, состояние лога, последние запросы |
| `GET /api/history?seconds=600&step=5` | серии точек для графиков |
| `GET /api/requests?limit=50` | завершённые запросы из лога |
| `GET /api/stream` | SSE `event: now` каждые `poll_period_s` |
| `GET /metrics` | собственные метрики монитора в Prometheus-формате (`tfmon_*`) |
| `GET /health` | живость |

Хранение: SQLite WAL, `samples` с частотой 1 Гц (7 дней), `requests` (30 дней),
чистка раз в час.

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
src/app.rs         скрейпер, скорости по дельтам счётчиков, хвост лога по SSH
src/db.rs          схема SQLite, бакетирование истории, ретеншн
src/server.rs      маршруты axum, SSE, свои метрики
src/dashboard.html встроенный дашборд
monitor.py         stdlib-прототип той же логики (для сверки)
samples/           артефакты исследования: метрики, статус, логи, перестановки пулов
SPEC.md            замеры и заметки по дизайну
```

`SPEC.md` и `samples/` — замеры, на которых построена реализация.
