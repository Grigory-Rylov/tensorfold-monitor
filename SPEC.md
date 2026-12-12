# tensorfold-monitor — мониторинг скорости декода TensorFold (192.168.1.213:8888)

Статус: исследование выполнено, дизайн зафиксирован, реализация не начата.
Дата исследования: 2026-12-12. Все числа ниже — реальные замеры, не оценки.

## 1. Задача

Нужен веб-мониторинг скорости декода на сервере `g@192.168.1.213`
(DGX Spark, `gx10-ab6b`, aarch64, 20 CPU), где TensorFold обслуживает
`DeepSeek-V4.1-Flash-1017` (EXL3, TP2) на порту 8888. Хочется видеть:

- суммарную скорость декода (tok/s) сейчас;
- скорость по каждому потоку/запросу (per-stream tok/s);
- prefill/queue/TTFT и давление на KV-кэш;
- историю (графики за минуты/часы), а не только мгновенный снимок.

Монитор ставится на текущую машину `ai` / `192.168.1.212` (там же, откуда
ходят клиенты), слушает свой порт, ходит на 8888 по HTTP и на хост по SSH.

## 2. Что есть на сервере (проверено)

Контейнер: `dsv41-1017-exl3-tf` (образ `tensorfold-dsv41:exl3-tp2-af5707569cd8`),
up 16h. На хосте слушают: `0.0.0.0:8888` (TensorFold), `0.0.0.0:22`,
`127.0.0.1:11000` (DGX Dashboard, React SPA — к TensorFold отношения не имеет),
`127.0.0.1:28028`. Порты 8898/8899 на 212 свободны.

### 2.1 HTTP-эндпоинты TensorFold

| Путь | Код | Что отдаёт |
|---|---|---|
| `GET /` | 200 | JSON статуса (см. §2.2) |
| `GET /health` | 200 | тот же JSON; `?reset_peak=1` сбрасывает `memory.peak` |
| `GET /metrics` | 200 | Prometheus text 0.0.4, 337 сэмплов `tensorfold:*` (120 counter, 37 gauge, 8 histogram) |
| `GET /v1/metrics` | 200 | то же самое |
| `GET /v1/models` | 200 | `max_model_len: 458752` |
| `POST /v1/chat/completions` | 200 | OpenAI-совместимый, `stream: true/false` |
| `POST /v1/completions` | 404 | нет |

Всё остальное — 404 с телом `{"error":{"message":"unknown path /..."}}`.
Проверены и НЕ существуют: `/stats`, `/status`, `/status/live`, `/streams`,
`/streams/status`, `/v1/streams`, `/v1/stats`, `/v1/requests`, `/v1/live`,
`/v1/queue`, `/queue`, `/live`, `/debug`, `/debug/pprof`, `/admin`,
`/admin/streams`, `/v1/admin/streams`, `/dashboard`, `/ui`, `/monitor`,
`/api/status`, `/metrics/json`, `/openapi.json`, `/docs`, `/tokenize`.

Вывод: **готового веб-мониторинга и API со списком потоков нет.** Есть только
Prometheus-метрики и JSON статуса. Свой веб-монитор писать надо.

Стоимость скрейпа: `/metrics` — 40 KB, 11 мс; опрос раз в 1 с безопасен.

### 2.2 JSON `GET /` (ключи)

`status, model, model_ids, max_batch_size(=4), warming, prompt_tokens_total,
cached_tokens_total, generation_tokens_total, memory{active,cache,peak},
live{connections,waiting,decode_tokens_per_second,prefill_tokens_per_second},
chats_continued, chats_continued_prefill_tokens, prompt_cache{...},
kv_shard{...}, pair{...}`

`live.decode_tokens_per_second` — живой агрегат по всем активным стримам
(колеблется 78–147 при 3–8 соединениях). `live.prefill_tokens_per_second`
обычно 0, подскакивает при prefill (наблюдал 805).

### 2.3 Метрики, пригодные для скорости декода

Счётчики (только по **завершённым** запросам — важно, см. §3):

- `tensorfold:generation_tokens_total` — сгенерированные токены завершённых;
- `tensorfold:decode_rounds_total` — декод-раунды завершённых;
- `tensorfold:request_decode_seconds_sum` / `_count` — время декода;
  HELP: «Its sum over generation_tokens_total is the decode rate»;
- `tensorfold:request_time_per_output_token_seconds_sum/_count` — TPOT
  (от первого до последнего токена / (tokens-1));
- `tensorfold:time_to_first_token_seconds_*` — TTFT (histogram);
- `tensorfold:request_prefill_seconds_*`, `request_latency_seconds_*`,
  `e2e_request_latency_seconds_*` — histogram'ы;
- `tensorfold:mtp_drafted_total`, `mtp_accepted_total` — спекулятивный декод
  (алиасы `spec_decode_num_{draft,accepted}_tokens_total`).

Гейджи:

- `tensorfold:requests_running` (= `num_requests_running`), `requests_waiting`;
- `tensorfold:generation_tokens_running` — токены в живых стримах;
- `tensorfold:kv_cache_usage_ratio{pool="N"}` (= `kv_cache_usage_perc{stream="N"}`),
  `tensorfold:kv_shard_part_live{part="N"}`, `..._part_free`, `..._part_rows`;
- `tensorfold:device_memory_bytes`, `device_memory_peak_bytes`;
- `tensorfold:preemptions_total`, `client_disconnections_total`;
- `tensorfold:pair_*` (health пары rank'ов), `kv_shard_*` (carry/move/stale).

Формулы, проверенные на реальном снимке (`samples/metrics-2026-12-12.txt`):

```
aggregate decode tok/s = generation_tokens_total / request_decode_seconds_sum
                       = 2541747 / 72359 ≈ 35.1 tok/s (среднее за всё время)
mean per-request decode = 1 / (TPOT_sum / TPOT_count) = 42.3 tok/s
tokens per decode round = generation_tokens_total / decode_rounds_total = 2.69
MTP acceptance          = mtp_accepted_total / mtp_drafted_total = 0.643
```

Мгновенные скорости считаются по дельте счётчиков между скрейпами
(окно 1–10 с), см. `samples/probe_decode_rate.py`:
за 10 с получено `rounds/s = 2.70` при `requests_running = 4`
→ 0.68 раунд/с на стрим, `tokens/round = 5.11`, `acceptance = 0.867`.

### 2.4 Per-stream: чего нет и почему

Единственные метрики с меткой потока — `kv_cache_usage_ratio{pool="N"}` и
`kv_cache_usage_perc{stream="N"}`. Это **заполнение KV-кэша стрима**, не
скорость. Плюс метки нестабильны: между скрейпами нумерация pool/stream
переставляется (см. `samples/pool-permutation.txt`: было `{0,1}`, через
секунду `{0,1,2}`, значения прыгают 0.07 → 0.50 → 0.23 при живых стримах).
Привязывать «поток №k» к конкретному запросу по этим меткам нельзя.

**Скорость отдельного потока из HTTP-метрик не выводится.** Три источника,
которые дают per-request числа:

1. **Финальный чанк стрима клиента** — сервер сам считает:
   `tensorfold.tokens_per_second` (напр. 49.1 при клиентских 124 tok/s по
   чанкам — считается по `seconds`, т.е. с prefill), `tensorfold.seconds`,
   `prefill_seconds`, `time_to_first_token`, и блок
   `speculative{rounds,drafted,accepted,acceptance_rate,tokens_per_round}`.
   В нестримовом ответе — тот же блок в `tensorfold`.
   `usage.completion_tokens` — официальное число токенов.
2. **Клиентский замер по чанкам** — время между первым и последним
   содержательным чанком; сервер отдаёт чанки пачками (наблюдал: 4 чанка
   за 0.3 с при 13.9 с ожидания — стриминг буферизуется по раундам
   спекулятивного декода). Поэтому клиентский tok/s занижен для коротких
   ответов (3.2 tok/s при 35 чанках/11 с) и завышен/шумный для длинных.
3. **Логи контейнера на хосте** (`docker logs -t dsv41-1017-exl3-tf`):
   ```
   info: prompt cache: 79419 tokens, resumed at 77824, kept 0; ...
   [tensorfold] done chatcmpl-… prompt=79419 cached=77824 thinking=True
                effort=high tokens=42 sha=… finish=stop rounds=10 accepted=…/…
   [tensorfold] ended chatcmpl-… reason=client-left prompt=… tokens=… after=…s
   ```
   `done` идёт сразу после завершения; длительность ≈ `done_ts − prompt_cache_ts`
   (prompt-cache строка печатается при приёме запроса). Так получаются
   per-request tok/s, rounds, acceptance для **всех** клиентов, включая чужие.
   Наблюдённые значения: 30–62 tok/s на стрим при живых 3–4, 131 tok/s на
   длинном (3609 токенов / 27.45 с), 500–1600 tok/s на коротких пачках.

Итог: **per-stream мониторинг реализуется только через парсинг логов хоста**
(+ опционально через собственные клиентские замеры). Никакого API для этого нет.

## 3. Подводные камни (важно для реализации)

- Счётчики `generation_tokens_total` / `decode_rounds_total` учитывают
  **только завершённые** запросы: во время длинного стрима они не растут.
  Мгновенный tok/s по ним = 0 в тишине и «пила» при завершении пачек.
  Поэтому мгновенную скорость надо брать из `live.decode_tokens_per_second`
  (гейдж), а историю/средние — из дельт счётчиков с окном ≥10 с.
- `live.decode_tokens_per_second` — агрегат по живым стримам, не per-request.
- Метки `pool`/`stream` переставляются между скрейпами (см. выше).
- `kv_cache_usage_ratio` — доля от `context window` стрима, а не от пула;
  окно 458752 токена (`TF_DS_WINDOW`).
- Стриминг буферизуется: TTFT ≠ первый чанк; в ответе есть отдельное
  `time_to_first_token`.
- `thinking=True` по умолчанию; если ответ упёрся в `max_tokens` во время
  reasoning, `content` пустой, весь текст в `reasoning_content` (в логах
  предупреждение). Для замеров скорости это не влияет, для UI — учитывать.
- Сброс пика памяти: `GET /health?reset_peak=1` (проверено: peak = active).
- На 212 нет `aiohttp`/`flask`; есть Python 3.12 + stdlib + sqlite 3.45.
  `systemctl --user` в состоянии `degraded`, sudo нет — сервис ставить
  user-юнитом или через `nohup`/`tmux`.
- SSH `g@192.168.1.213` работает по ключу без пароля (`~/.ssh/id_ed25519`).

## 4. Дизайн монитора

Один файл `monitor.py` (stdlib: `http.server`, `urllib`, `sqlite3`,
`subprocess`, `threading`) + один HTML, отдаваемый тем же сервером.
Порт **8899** на 0.0.0.0 (доступен как `http://192.168.1.212:8899/`).

### 4.1 Сборщик (background threads)

1. **Scraper** — каждые 1.0 с:
   - `GET /metrics` → парсинг в `dict[name][labels] = float`;
   - `GET /` → `live`, `memory`, `requests_*`, `pair`;
   - запись в SQLite `samples(ts, decode_tps, prefill_tps, running, waiting,
     gen_tokens_total, decode_rounds_total, decode_seconds_sum, mtp_drafted,
     mtp_accepted, kv_usage_json, mem_active, mem_peak)`.
2. **Derived rates** — по скользящему окну 10 с (хранить последние 15 снимков):
   - `decode_tps_window = Δgeneration_tokens_total / Δt`;
   - `rounds_per_s = Δdecode_rounds_total / Δt`;
   - `tokens_per_round = Δgen / Δrounds`;
   - `acceptance = Δaccepted / Δdrafted`;
   - `tpot_mean = ΔTPOT_sum / ΔTPOT_count`;
   - `ttft_p50/p95` из histogram-бакетов (интерполяция по `le`).
3. **Log tailer** — `ssh g@192.168.1.213 'docker logs -f --since 1m -t
   dsv41-1017-exl3-tf'`, парсинг строк:
   - `info: prompt cache:` → запомнить ts (start запроса);
   - `done chatcmpl-… tokens=N rounds=R accepted=a/b … finish=…` →
     `req{id, tokens, rounds, accept_rate, dur=ts−start, tok_s=tokens/dur}`;
   - `ended chatcmpl-… reason=client-left … after=Xs` → прерванный запрос;
   - запись в `requests(ts, id, tokens, rounds, accept_rate, dur, tok_s, finish)`.
   Переподключение при обрыве SSH (backoff 5 с), `docker logs --since` при
   реконнекте, чтобы не терять хвост.

### 4.2 API монитора (для UI и для внешних клиентов)

| Путь | Ответ |
|---|---|
| `GET /` | HTML-дашборд |
| `GET /api/now` | текущий снимок: live-гейджи, derived rates, per-pool KV, pair |
| `GET /api/history?seconds=600&step=5` | массивы точек для графиков |
| `GET /api/requests?limit=50` | последние запросы из лога (id, tok/s, rounds, acceptance) |
| `GET /api/stream` | SSE-поток: `event: now` каждую секунду |
| `GET /metrics` | собственные метрики монитора в Prometheus-формате (для внешнего Prometheus) |

### 4.3 UI (одна страница, без внешних CDN)

- Верх: карточки `decode tok/s (live)`, `decode tok/s (10s window)`,
  `running / waiting`, `tokens/round`, `acceptance`, `KV% по пулам`,
  `mem active/peak`, `pair healthy`.
- Графики (inline SVG, без библиотек): decode tok/s, rounds/s, tokens/round,
  acceptance, TTFT p50/p95, KV по пулам — окно 5 мин / 1 ч (переключатель).
- Таблица «потоки» — из `/api/requests`: последние N завершённых запросов с
  per-request tok/s, rounds, acceptance, finish. Живые запросы видны только
  косвенно (running/waiting + KV), т.к. API их не отдаёт.
- Цвет: зелёный/жёлтый/красный по порогам (tok/s, acceptance < 0.5, waiting>0,
  KV > 0.9, pair broken).

### 4.4 Хранение и ретеншн

SQLite `monitor.db`, WAL. `samples` — 1 Гц, хранить 7 дней, чистить раз в час
(`DELETE WHERE ts < now-7d`). `requests` — 30 дней. Индексы по `ts`.

### 4.5 Конфиг (env или CLI)

`TF_URL=http://192.168.1.213:8888`, `SSH_HOST=g@192.168.1.213`,
`CONTAINER=dsv41-1017-exl3-tf`, `PORT=8899`, `SAMPLE_HZ=1`,
`LOG_TAIL=1` (можно выключить, если SSH недоступен).

### 4.6 Запуск

```
cd ~/projects/tensorfold-monitor
python3 monitor.py --port 8899
# либо user-юнит ~/.config/systemd/user/tensorfold-monitor.service
#   ExecStart=/usr/bin/python3 %h/projects/tensorfold-monitor/monitor.py
#   Restart=always
# systemctl --user enable --now tensorfold-monitor
```

## 5. План реализации

1. `monitor.py`: парсер Prometheus-текста + скрейпер + SQLite-схема + `/api/now`.
2. Derived rates (окно 10 с) + histogram-перцентили.
3. Log tailer через SSH + парсинг `done`/`ended` + таблица запросов.
4. HTML/SVG-дашборд + SSE.
5. `/metrics` монитора (экспорт собственных метрик).
6. systemd --user юнит, ретеншн, реконнект SSH.
7. Проверка: запустить под нагрузкой (2–3 параллельных стрима из curl),
   сверить `decode_tps_window` с `live.decode_tokens_per_second` и с
   `tensorfold.tokens_per_second` из финальных чанков; проверить, что
   per-request tok/s из логов совпадает с клиентским замером ±20%.

## 6. Артефакты исследования (в этом репозитории)

- `samples/metrics-2026-12-12.txt` — полный снимок `/metrics` (667 строк).
- `samples/status.json` — снимок `GET /`.
- `samples/server-log-excerpt.txt` — 400 строк `docker logs -t` (форматы `done`,
  `prompt cache`, `ended`, 404-логи).
- `samples/probe_decode_rate.py` — скрипт: скрейп + параллельный стрим +
  вывод live-гейджа, `generation_tokens_running`, KV по пулам каждые 0.5 с.
- `samples/derived-rates.txt` — вычисленные агрегаты (35.1 tok/s среднее,
  42.3 tok/s средний TPOT, 2.69 токена/раунд, acceptance 0.643).
- `samples/pool-permutation.txt` — доказательство нестабильности меток pool.

## 7. Открытые вопросы

- Точная семантика `live.decode_tokens_per_second` (окно сглаживания, включает
  ли prefill) — не задокументирована; сверить на управляемой нагрузке.
- Можно ли включить в контейнере более подробный лог (per-round тайминги)?
  В бинаре `/opt/tensorfold/bin/tensorfold` строк маршрутов нет (собран Zig,
  не stripped — можно копать `strings`, но пока не нужно).
- Есть ли `--metrics-detailed`/env-флаг у TensorFold — не найдено в
  `docker inspect` (перечислены все `TF_*` переменные, см. лог).
