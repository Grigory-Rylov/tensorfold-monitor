use crate::config::Config;
use crate::db::{SampleRow, Store};
use crate::prom::{self, PromMetrics};
use anyhow::Result;
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub fn now_epoch() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

#[derive(Debug, Clone, Copy, Default)]
pub struct Counters {
    pub gen: f64,
    pub rounds: f64,
    pub decode_s: f64,
    pub drafted: f64,
    pub accepted: f64,
    pub tpot_sum: f64,
    pub tpot_count: f64,
    pub prompt_total: f64,
    pub cached_total: f64,
    pub prefill_s_sum: f64,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct Derived {
    pub win_tps: Option<f64>,
    pub prefill_peak: Option<f64>,
    /// Seconds since the prefill gauge last read non-zero (None if never seen).
    pub prefill_last_s: Option<f64>,
    /// Prompt tokens actually computed (prompt_total − cached_total) per second
    /// over the window. This is the only prefill signal that does not depend on
    /// catching a sub-second burst with a 1-5 s scrape.
    pub prefill_tps: Option<f64>,
    /// Share of prompt tokens served from the prompt cache.
    pub cache_hit: Option<f64>,
    /// Prefill throughput during actual prefill compute: computed prompt tokens
    /// divided by the prefill seconds spent on them (not wall time).
    pub prefill_eff: Option<f64>,
    /// Share of wall time spent inside prompt passes (0..1) — the honest
    /// answer to "how much prefill is happening", independent of burst credit.
    pub prefill_share: Option<f64>,
    pub rounds_s: Option<f64>,
    pub acceptance: Option<f64>,
    pub tpot_mean: Option<f64>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct Live {
    pub connections: Option<f64>,
    pub waiting: Option<f64>,
    pub decode_tps: Option<f64>,
    pub prefill_tps: Option<f64>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct PartStat {
    pub part: String,
    pub live_rows: f64,
    pub kept_rows: f64,
    pub free_rows: f64,
    pub rows: f64,
    pub occupancy: f64,
    pub live_streams: f64,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct Memory {
    pub active: Option<i64>,
    pub peak: Option<i64>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct Pair {
    pub broken: Option<f64>,
    pub stalled: Option<f64>,
    pub failed: Option<f64>,
    pub busy_ms: Option<f64>,
    pub stall_ms: Option<f64>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct Snapshot {
    pub ts: f64,
    pub model: Option<String>,
    pub status: Option<String>,
    pub warming: Option<bool>,
    pub max_batch_size: Option<i64>,
    pub live: Live,
    pub derived: Derived,
    pub running: Option<f64>,
    pub waiting: Option<f64>,
    pub gen_running: Option<f64>,
    pub kv: BTreeMap<String, f64>,
    pub kv_parts: Vec<PartStat>,
    pub kv_shard: BTreeMap<String, BTreeMap<String, f64>>,
    pub memory: Memory,
    pub prompt_cache: serde_json::Value,
    pub pair: Pair,
    pub counters: CountersOut,
    pub preemptions: Option<f64>,
    pub disconnections: Option<f64>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct CountersOut {
    pub gen: f64,
    pub rounds: f64,
    pub decode_s: f64,
    pub drafted: f64,
    pub accepted: f64,
    pub tpot_sum: f64,
    pub tpot_count: f64,
}

pub struct Monitor {
    pub cfg: Config,
    pub store: Arc<Store>,
    pub latest: Mutex<Snapshot>,
    pub window: Mutex<VecDeque<(f64, Counters)>>,
    pub prefill_window: Mutex<VecDeque<(f64, f64)>>,
    pub prefill_last: Mutex<Option<f64>>,
}

impl Monitor {
    pub fn new(cfg: Config, store: Arc<Store>) -> Arc<Self> {
        Arc::new(Monitor {
            cfg,
            store,
            latest: Mutex::new(Snapshot::default()),
            window: Mutex::new(VecDeque::new()),
            prefill_window: Mutex::new(VecDeque::new()),
            prefill_last: Mutex::new(None),
        })
    }

    pub fn snapshot(&self) -> Snapshot {
        self.latest.lock().unwrap().clone()
    }

    // ---------------------------------------------------------------- scrape

    pub async fn scrape_once(&self, client: &reqwest::Client) -> Result<()> {
        let t0 = now_epoch();
        let metrics_text = match self.fetch(client, "/metrics").await {
            Ok(t) => t,
            Err(e) => {
                let mut snap = Snapshot::default();
                snap.ts = t0;
                snap.error = Some(format!("metrics: {e}"));
                *self.latest.lock().unwrap() = snap;
                return Ok(());
            }
        };
        let status_text = self.fetch(client, "/").await.unwrap_or_default();

        let metrics: PromMetrics = prom::parse(&metrics_text);
        let status: serde_json::Value = serde_json::from_str(&status_text).unwrap_or_default();
        let ts = t0;

        let live_json = status.get("live").cloned().unwrap_or_default();
        let memory_json = status.get("memory").cloned().unwrap_or_default();
        let num = |v: &serde_json::Value, k: &str| v.get(k).and_then(|x| x.as_f64());

        let mut kv = BTreeMap::new();
        for s in prom::labeled(&metrics, "tensorfold:kv_cache_usage_ratio") {
            kv.insert(
                s.labels.get("pool").cloned().unwrap_or_else(|| "?".into()),
                s.value,
            );
        }
        let mut kv_shard: BTreeMap<String, BTreeMap<String, f64>> = BTreeMap::new();
        for name in [
            "kv_shard_part_live",
            "kv_shard_part_free",
            "kv_shard_part_rows",
            "kv_shard_part_live_rows",
            "kv_shard_part_kept_rows",
        ] {
            let key = name.trim_start_matches("kv_shard_").to_string();
            let mut m = BTreeMap::new();
            for s in prom::labeled(&metrics, &format!("tensorfold:{name}")) {
                m.insert(
                    s.labels.get("part").cloned().unwrap_or_else(|| "?".into()),
                    s.value,
                );
            }
            kv_shard.insert(key, m);
        }

        // One part per TP rank: this is the only per-node view TensorFold exposes.
        let get = |group: &str, part: &str| {
            kv_shard
                .get(group)
                .and_then(|m| m.get(part))
                .copied()
                .unwrap_or(0.0)
        };
        // `kv_shard_part_rows` carries no labels: it is the per-part capacity,
        // identical for every part (checked against status.json per_part sums).
        let part_capacity = kv_shard
            .get("part_rows")
            .and_then(|m| m.values().next().copied())
            .unwrap_or(0.0);
        let part_labels: BTreeSet<String> = [
            "part_free",
            "part_live",
            "part_live_rows",
            "part_kept_rows",
        ]
        .into_iter()
        .filter_map(|group| kv_shard.get(group))
        .flat_map(|m| m.keys().cloned())
        .collect();
        let mut kv_parts: Vec<PartStat> = part_labels
            .into_iter()
            .map(|part| {
                let live_rows = get("part_live_rows", &part);
                let kept_rows = get("part_kept_rows", &part);
                PartStat {
                    live_rows,
                    kept_rows,
                    free_rows: get("part_free", &part),
                    rows: part_capacity,
                    occupancy: if part_capacity > 0.0 {
                        (live_rows + kept_rows) / part_capacity
                    } else {
                        0.0
                    },
                    live_streams: get("part_live", &part),
                    part,
                }
            })
            .collect();
        kv_parts.sort_by(|a, b| a.part.cmp(&b.part));

        let counters = Counters {
            gen: prom::metric(&metrics, "tensorfold:generation_tokens_total").unwrap_or(0.0),
            rounds: prom::metric(&metrics, "tensorfold:decode_rounds_total").unwrap_or(0.0),
            decode_s: prom::metric(&metrics, "tensorfold:request_decode_seconds_sum").unwrap_or(0.0),
            drafted: prom::metric(&metrics, "tensorfold:mtp_drafted_total").unwrap_or(0.0),
            accepted: prom::metric(&metrics, "tensorfold:mtp_accepted_total").unwrap_or(0.0),
            tpot_sum: prom::metric(
                &metrics,
                "tensorfold:request_time_per_output_token_seconds_sum",
            )
            .unwrap_or(0.0),
            tpot_count: prom::metric(
                &metrics,
                "tensorfold:request_time_per_output_token_seconds_count",
            )
            .unwrap_or(0.0),
            prompt_total: prom::metric(&metrics, "tensorfold:prompt_tokens_total").unwrap_or(0.0),
            cached_total: prom::metric(&metrics, "tensorfold:prompt_tokens_cached_total")
                .unwrap_or(0.0),
            prefill_s_sum: prom::metric(&metrics, "tensorfold:request_prefill_seconds_sum")
                .unwrap_or(0.0),
        };

        let buckets = prom::ttft_buckets(&metrics);
        let ttft_p50 = prom::hist_percentile(buckets.clone(), 0.50);
        let ttft_p95 = prom::hist_percentile(buckets, 0.95);

        // `live.prefill_tokens_per_second` is a burst gauge: it is non-zero only
        // while a prompt pass runs, so it reads 0 most of the time. Keep the peak
        // over the window so the dashboard can show sustained prefill activity.
        let prefill_now = num(&live_json, "prefill_tokens_per_second").unwrap_or(0.0);
        let prefill_peak = {
            let mut pw = self.prefill_window.lock().unwrap();
            pw.push_back((ts, prefill_now));
            while pw
                .front()
                .map(|(t, _)| *t < ts - self.cfg.window_s)
                .unwrap_or(false)
            {
                pw.pop_front();
            }
            pw.iter().map(|(_, v)| *v).fold(0.0_f64, f64::max)
        };
        if prefill_now > 0.0 {
            *self.prefill_last.lock().unwrap() = Some(ts);
        }
        let prefill_last_s = self.prefill_last.lock().unwrap().map(|t| (ts - t).max(0.0));

        let derived = {
            let mut window = self.window.lock().unwrap();
            window.push_back((ts, counters));
            while window.len() > 2 {
                match window.front() {
                    Some((t, _)) if *t < ts - self.cfg.window_s - 5.0 => {
                        window.pop_front();
                    }
                    _ => break,
                }
            }
            let mut d = derive(&window, ts, self.cfg.window_s);
            d.prefill_peak = Some(prefill_peak);
            d.prefill_last_s = prefill_last_s;
            d
        };

        let running = prom::metric(&metrics, "tensorfold:requests_running");
        let waiting = prom::metric(&metrics, "tensorfold:requests_waiting");
        let pair_broken = prom::metric(&metrics, "tensorfold:pair_broken").unwrap_or(0.0);

        let row = SampleRow {
            ts,
            live_decode: num(&live_json, "decode_tokens_per_second"),
            live_prefill: num(&live_json, "prefill_tokens_per_second"),
            running,
            waiting,
            gen_total: counters.gen,
            rounds_total: counters.rounds,
            decode_seconds_sum: counters.decode_s,
            mtp_drafted: counters.drafted,
            mtp_accepted: counters.accepted,
            tpot_sum: counters.tpot_sum,
            tpot_count: counters.tpot_count,
            ttft_p50,
            ttft_p95,
            win_tps: derived.win_tps,
            rounds_s: derived.rounds_s,
            acceptance: derived.acceptance,
            tpot_mean: derived.tpot_mean,
            kv_json: serde_json::to_string(
                &kv_parts
                    .iter()
                    .map(|p| (format!("part{}", p.part), p.occupancy))
                    .collect::<BTreeMap<String, f64>>(),
            )
            .unwrap_or_else(|_| "{}".into()),
            mem_active: num(&memory_json, "active").map(|v| v as i64),
            mem_peak: num(&memory_json, "peak").map(|v| v as i64),
            pair_broken: pair_broken as i64,
            prompt_total: counters.prompt_total,
            cached_total: counters.cached_total,
            prefill_seconds_sum: counters.prefill_s_sum,
            prefill_tps: derived.prefill_tps,
            cache_hit: derived.cache_hit,
            prefill_eff: derived.prefill_eff,
            prefill_share: derived.prefill_share,
        };
        if let Err(e) = self.store.add_sample(&row) {
            eprintln!("db sample: {e}");
        }

        let snap = Snapshot {
            ts,
            model: status
                .get("model")
                .and_then(|v| v.as_str())
                .map(str::to_string),
            status: status
                .get("status")
                .and_then(|v| v.as_str())
                .map(str::to_string),
            warming: status.get("warming").and_then(|v| v.as_bool()),
            max_batch_size: status.get("max_batch_size").and_then(|v| v.as_i64()),
            live: Live {
                connections: num(&live_json, "connections"),
                waiting: num(&live_json, "waiting"),
                decode_tps: num(&live_json, "decode_tokens_per_second"),
                prefill_tps: num(&live_json, "prefill_tokens_per_second"),
            },
            derived,
            running,
            waiting,
            gen_running: prom::metric(&metrics, "tensorfold:generation_tokens_running"),
            kv,
            kv_parts,
            kv_shard,
            memory: Memory {
                active: num(&memory_json, "active").map(|v| v as i64),
                peak: num(&memory_json, "peak").map(|v| v as i64),
            },
            prompt_cache: status
                .get("prompt_cache")
                .cloned()
                .unwrap_or(serde_json::Value::Null),
            pair: Pair {
                broken: prom::metric(&metrics, "tensorfold:pair_broken"),
                stalled: prom::metric(&metrics, "tensorfold:pair_stalled"),
                failed: prom::metric(&metrics, "tensorfold:pair_failed"),
                busy_ms: prom::metric(&metrics, "tensorfold:pair_busy_ms"),
                stall_ms: prom::metric(&metrics, "tensorfold:pair_stall_ms"),
            },
            counters: CountersOut {
                gen: counters.gen,
                rounds: counters.rounds,
                decode_s: counters.decode_s,
                drafted: counters.drafted,
                accepted: counters.accepted,
                tpot_sum: counters.tpot_sum,
                tpot_count: counters.tpot_count,
            },
            preemptions: prom::metric(&metrics, "tensorfold:preemptions_total"),
            disconnections: prom::metric(&metrics, "tensorfold:client_disconnections_total"),
            error: None,
        };
        *self.latest.lock().unwrap() = snap;
        Ok(())
    }

    async fn fetch(&self, client: &reqwest::Client, path: &str) -> Result<String> {
        let url = format!("{}{}", self.cfg.tf_url.trim_end_matches('/'), path);
        let resp = client.get(url).send().await?.error_for_status()?;
        Ok(resp.text().await?)
    }

    pub async fn scraper_loop(self: Arc<Self>) {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
            .expect("http client");
        let period = Duration::from_secs_f64(self.cfg.poll_period_s);
        let mut ticker = tokio::time::interval(period);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            ticker.tick().await;
            if let Err(e) = self.scrape_once(&client).await {
                eprintln!("scrape: {e}");
            }
        }
    }

    pub async fn prune_loop(self: Arc<Self>) {
        let mut ticker = tokio::time::interval(Duration::from_secs(3600));
        loop {
            ticker.tick().await;
            if let Err(e) = self.store.prune(self.cfg.samples_retention_days) {
                eprintln!("prune: {e}");
            }
        }
    }
}

fn derive(window: &VecDeque<(f64, Counters)>, ts: f64, window_s: f64) -> Derived {
    let empty = Derived::default();
    let mut reference: Option<&(f64, Counters)> = None;
    for item in window.iter() {
        if ts - item.0 >= window_s {
            reference = Some(item);
        }
    }
    let reference = match reference {
        Some(r) => r,
        None => match window.front() {
            Some(r) if window.len() > 1 => r,
            _ => return empty,
        },
    };
    let dt = ts - reference.0;
    if dt <= 0.0 {
        return empty;
    }
    let now = window.back().map(|x| x.1).unwrap_or_default();
    let prev = reference.1;
    let d_gen = now.gen - prev.gen;
    let d_rounds = now.rounds - prev.rounds;
    let d_drafted = now.drafted - prev.drafted;
    let d_accepted = now.accepted - prev.accepted;
    let d_tpot_sum = now.tpot_sum - prev.tpot_sum;
    let d_tpot_count = now.tpot_count - prev.tpot_count;
    let d_prompt = now.prompt_total - prev.prompt_total;
    let d_cached = now.cached_total - prev.cached_total;
    let d_prefill_s = now.prefill_s_sum - prev.prefill_s_sum;
    Derived {
        win_tps: (d_gen >= 0.0).then(|| d_gen / dt),
        prefill_peak: None,
        prefill_last_s: None,
        // Prompt counters are credited when a request FINISHES, so a delta can
        // land in one scrape while representing minutes of GPU work. Dividing
        // that delta by wall time invents absurd rates (226k tokens credited in
        // one 10 s window -> 21k tok/s). Only report the wall-time rate when the
        // prefill time actually fits inside the window.
        prefill_tps: (d_prompt >= 0.0
            && d_cached >= 0.0
            && d_prefill_s > 0.0
            && d_prefill_s <= dt * 1.05)
        .then(|| ((d_prompt - d_cached).max(0.0)) / dt),
        cache_hit: (d_prompt > 0.0).then(|| (d_cached / d_prompt).clamp(0.0, 1.0)),
        prefill_eff: (d_prefill_s > 0.0)
            .then(|| ((d_prompt - d_cached).max(0.0)) / d_prefill_s),
        // Same guard: a burst credit can represent more prefill seconds than the
        // window has wall seconds, so the share is only valid when it fits.
        prefill_share: (d_prefill_s >= 0.0 && d_prefill_s <= dt * 1.05)
            .then(|| (d_prefill_s / dt).clamp(0.0, 1.0)),
        rounds_s: (d_rounds >= 0.0).then(|| d_rounds / dt),
        acceptance: (d_drafted > 0.0).then(|| d_accepted / d_drafted),
        tpot_mean: (d_tpot_count > 0.0).then(|| d_tpot_sum / d_tpot_count),
    }
}
