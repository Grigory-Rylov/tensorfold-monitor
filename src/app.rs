use crate::config::Config;
use crate::db::{FinishedRequest, SampleRow, Store};
use crate::prom::{self, PromMetrics};
use anyhow::Result;
use serde::Serialize;
use std::collections::{BTreeMap, HashMap, VecDeque};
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
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct Derived {
    pub win_tps: Option<f64>,
    pub prefill_peak: Option<f64>,
    /// Seconds since the prefill gauge last read non-zero (None if never seen).
    pub prefill_last_s: Option<f64>,
    pub rounds_s: Option<f64>,
    pub tok_round: Option<f64>,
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
pub struct LogState {
    pub connected: bool,
    pub last_line: Option<String>,
    pub error: Option<String>,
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
    pub log: LogState,
    pub requests: Vec<FinishedRequestOut>,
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

#[derive(Debug, Clone, Serialize)]
pub struct FinishedRequestOut {
    pub ts: f64,
    pub id: String,
    pub tokens: i64,
    pub rounds: Option<i64>,
    pub accepted: Option<i64>,
    pub drafted: Option<i64>,
    pub dur: Option<f64>,
    pub tok_s: Option<f64>,
    pub finish: String,
    pub interrupted: bool,
}

impl From<&FinishedRequest> for FinishedRequestOut {
    fn from(q: &FinishedRequest) -> Self {
        FinishedRequestOut {
            ts: q.ts,
            id: q.id.clone(),
            tokens: q.tokens,
            rounds: q.rounds,
            accepted: q.accepted,
            drafted: q.drafted,
            dur: q.dur,
            tok_s: q.tok_s,
            finish: q.finish.clone(),
            interrupted: q.interrupted,
        }
    }
}

pub struct Monitor {
    pub cfg: Config,
    pub store: Arc<Store>,
    pub latest: Mutex<Snapshot>,
    pub window: Mutex<VecDeque<(f64, Counters)>>,
    pub prefill_window: Mutex<VecDeque<(f64, f64)>>,
    pub prefill_last: Mutex<Option<f64>>,
    pub recent: Mutex<VecDeque<FinishedRequestOut>>,
    pub log_state: Mutex<LogState>,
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
            recent: Mutex::new(VecDeque::new()),
            log_state: Mutex::new(LogState::default()),
        })
    }

    pub fn snapshot(&self) -> Snapshot {
        let mut snap = self.latest.lock().unwrap().clone();
        snap.log = self.log_state.lock().unwrap().clone();
        snap.requests = self.recent.lock().unwrap().iter().cloned().collect();
        snap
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
        let part_labels: std::collections::BTreeSet<String> = [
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
                let rows = part_capacity;
                let live_rows = get("part_live_rows", &part);
                let kept_rows = get("part_kept_rows", &part);
                let free_rows = get("part_free", &part);
                PartStat {
                    live_rows,
                    kept_rows,
                    free_rows,
                    rows,
                    occupancy: if rows > 0.0 {
                        (live_rows + kept_rows) / rows
                    } else {
                        0.0
                    },
                    live_streams: get("part_live", &part),
                    part,
                }
            })
            .collect();
        kv_parts.sort_by(|a, b| a.part.cmp(&b.part));

        // History keeps ranks only: pool labels permute between scrapes and
        // `kv_shard_part_rows` is unlabeled, so both are useless as series keys.
        let kv_hist: BTreeMap<String, f64> = kv_parts
            .iter()
            .map(|p| (format!("part{}", p.part), p.occupancy))
            .collect();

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
            while pw.front().map(|(t, _)| *t < ts - self.cfg.window_s).unwrap_or(false) {
                pw.pop_front();
            }
            pw.iter().map(|(_, v)| *v).fold(0.0_f64, f64::max)
        };
        if prefill_now > 0.0 {
            *self.prefill_last.lock().unwrap() = Some(ts);
        }
        let prefill_last_s = self
            .prefill_last
            .lock()
            .unwrap()
            .map(|t| (ts - t).max(0.0));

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
            tok_round: derived.tok_round,
            acceptance: derived.acceptance,
            tpot_mean: derived.tpot_mean,
            kv_json: serde_json::to_string(&kv_hist).unwrap_or_else(|_| "{}".into()),
            mem_active: num(&memory_json, "active").map(|v| v as i64),
            mem_peak: num(&memory_json, "peak").map(|v| v as i64),
            pair_broken: pair_broken as i64,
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
            log: LogState::default(),
            requests: Vec::new(),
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
            if let Err(e) = self.store.prune(
                self.cfg.samples_retention_days,
                self.cfg.requests_retention_days,
            ) {
                eprintln!("prune: {e}");
            }
        }
    }

    // --------------------------------------------------------------- log tail

    pub fn spawn_tailer(self: Arc<Self>) {
        if !self.cfg.log_tail || self.cfg.ssh_host.is_none() {
            let mut st = self.log_state.lock().unwrap();
            st.connected = false;
            st.error = Some("disabled".into());
            return;
        }
        tokio::task::spawn_blocking(move || self.tailer_blocking());
    }

    fn tailer_blocking(&self) {
        let mut seen: HashMap<String, f64> = HashMap::new();
        let mut pending: HashMap<i64, Vec<f64>> = HashMap::new();
        let mut since = "1m".to_string();
        loop {
            let cmd = vec![
                "ssh".to_string(),
                "-o".into(),
                "BatchMode=yes".into(),
                "-o".into(),
                "ConnectTimeout=8".into(),
                "-o".into(),
                "ServerAliveInterval=15".into(),
                "-o".into(),
                "ServerAliveCountMax=3".into(),
                self.cfg.ssh_host.clone().unwrap_or_default(),
                "docker".into(),
                "logs".into(),
                "-f".into(),
                "--since".into(),
                since.clone(),
                "-t".into(),
                self.cfg.container.clone(),
            ];
            match std::process::Command::new(&cmd[0])
                .args(&cmd[1..])
                .stdout(std::process::Stdio::piped())
                // `info:` lines go to stderr, `done`/`ended` to stdout — merge both
                .stderr(std::process::Stdio::piped())
                .spawn()
            {
                Ok(mut child) => {
                    {
                        let mut st = self.log_state.lock().unwrap();
                        st.connected = true;
                        st.error = None;
                    }
                    let stdout = child.stdout.take().unwrap();
                    let stderr = child.stderr.take().unwrap();
                    // interleave: read stdout on this thread, forward stderr lines too
                    let (tx, rx) = std::sync::mpsc::channel::<String>();
                    let tx2 = tx.clone();
                    std::thread::spawn(move || {
                        use std::io::BufRead;
                        for line in std::io::BufReader::new(stdout).lines().map_while(Result::ok) {
                            if tx.send(line).is_err() {
                                break;
                            }
                        }
                    });
                    std::thread::spawn(move || {
                        use std::io::BufRead;
                        for line in std::io::BufReader::new(stderr).lines().map_while(Result::ok) {
                            if tx2.send(line).is_err() {
                                break;
                            }
                        }
                    });
                    for line in rx {
                        self.handle_log_line(&line, &mut seen, &mut pending);
                    }
                    let code = child.wait().ok().and_then(|s| s.code());
                    let mut st = self.log_state.lock().unwrap();
                    st.connected = false;
                    st.error = Some(format!("ssh exited {}", code.unwrap_or(-1)));
                }
                Err(e) => {
                    let mut st = self.log_state.lock().unwrap();
                    st.connected = false;
                    st.error = Some(e.to_string());
                }
            }
            since = "2m".into();
            std::thread::sleep(Duration::from_secs(5));
        }
    }

    fn handle_log_line(
        &self,
        line: &str,
        seen: &mut HashMap<String, f64>,
        pending: &mut HashMap<i64, Vec<f64>>,
    ) {
        let Some((ts, rest)) = parse_log_ts(line) else {
            return;
        };
        {
            let mut st = self.log_state.lock().unwrap();
            st.last_line = Some(format_epoch(ts));
        }

        if let Some(c) = cache_re().captures(rest) {
            let prompt: i64 = c[1].parse().unwrap_or(-1);
            let list = pending.entry(prompt).or_default();
            list.push(ts);
            if list.len() > 8 {
                list.remove(0);
            }
            if pending.len() > 2000 {
                let cutoff = ts - 900.0;
                pending.retain(|_, v| v.last().map(|t| *t >= cutoff).unwrap_or(false));
            }
            return;
        }

        if let Some(c) = done_re().captures(rest) {
            let rid = c[1].to_string();
            if seen.contains_key(&rid) {
                return;
            }
            remember(seen, &rid, ts);
            let prompt: i64 = c[2].parse().unwrap_or(-1);
            let tokens: i64 = c[4].parse().unwrap_or(0);
            let finish = c[5].to_string();
            let rounds: i64 = c[6].parse().unwrap_or(0);
            let accepted: i64 = c[7].parse().unwrap_or(0);
            let drafted: i64 = c[8].parse().unwrap_or(0);
            let dur = pending.get_mut(&prompt).and_then(|starts| {
                let best = starts
                    .iter()
                    .copied()
                    .filter(|t| *t <= ts && ts - *t <= 900.0)
                    .fold(None::<f64>, |acc, t| Some(acc.map_or(t, |a| a.max(t))));
                if let Some(t) = best {
                    starts.retain(|x| (*x - t).abs() > f64::EPSILON);
                    Some(ts - t)
                } else {
                    None
                }
            });
            let req = FinishedRequest {
                ts,
                id: rid,
                tokens,
                rounds: Some(rounds),
                accepted: Some(accepted),
                drafted: Some(drafted),
                dur,
                tok_s: dur.filter(|d| *d > 0.0).map(|d| tokens as f64 / d),
                finish,
                interrupted: false,
            };
            self.store_finished(req);
            return;
        }

        if let Some(c) = ended_re().captures(rest) {
            let rid = c[1].to_string();
            if seen.contains_key(&rid) {
                return;
            }
            remember(seen, &rid, ts);
            let dur: f64 = c[3].parse().unwrap_or(0.0);
            let tokens: i64 = c[2].parse().unwrap_or(0);
            let req = FinishedRequest {
                ts,
                id: rid,
                tokens,
                rounds: None,
                accepted: None,
                drafted: None,
                dur: Some(dur),
                tok_s: (dur > 0.0).then(|| tokens as f64 / dur),
                finish: "client-left".into(),
                interrupted: true,
            };
            self.store_finished(req);
        }
    }

    fn store_finished(&self, req: FinishedRequest) {
        let out = FinishedRequestOut::from(&req);
        if let Err(e) = self.store.add_request(&req) {
            eprintln!("db request: {e}");
        }
        let mut recent = self.recent.lock().unwrap();
        recent.push_front(out);
        recent.truncate(200);
    }
}

fn remember(seen: &mut HashMap<String, f64>, key: &str, ts: f64) {
    seen.insert(key.to_string(), ts);
    if seen.len() > 5000 {
        let cutoff = ts - 86400.0;
        seen.retain(|_, v| *v >= cutoff);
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
    Derived {
        win_tps: (d_gen >= 0.0).then(|| d_gen / dt),
        prefill_peak: None,
        prefill_last_s: None,
        rounds_s: (d_rounds >= 0.0).then(|| d_rounds / dt),
        tok_round: (d_rounds > 0.0).then(|| d_gen / d_rounds),
        acceptance: (d_drafted > 0.0).then(|| d_accepted / d_drafted),
        tpot_mean: (d_tpot_count > 0.0).then(|| d_tpot_sum / d_tpot_count),
    }
}

// ------------------------------------------------------------------ log parse

fn parse_log_ts(line: &str) -> Option<(f64, &str)> {
    // 2026-12-12T09:07:54.885019990Z rest
    let z = line.find('Z')?;
    let stamp = &line[..z];
    let rest = line[z + 1..].trim_start();
    let (date, frac) = stamp.split_once('.')?;
    let naive = chrono::NaiveDateTime::parse_from_str(date, "%Y-%m-%dT%H:%M:%S").ok()?;
    let secs = naive.and_utc().timestamp() as f64;
    let frac_val = format!("0.{}", frac).parse::<f64>().ok()?;
    Some((secs + frac_val, rest))
}

pub fn format_epoch(ts: f64) -> String {
    chrono::DateTime::from_timestamp(ts as i64, 0)
        .map(|d| d.format("%Y-%m-%dT%H:%M:%S").to_string())
        .unwrap_or_default()
}

static CACHE_RE: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
static DONE_RE: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
static ENDED_RE: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();

fn cache_re() -> &'static regex::Regex {
    CACHE_RE.get_or_init(|| {
        regex::Regex::new(r"info: prompt cache: (\d+) tokens, resumed at (\d+), kept \d+").unwrap()
    })
}

fn done_re() -> &'static regex::Regex {
    DONE_RE.get_or_init(|| {
        regex::Regex::new(
            r"\[tensorfold\] done (chatcmpl-\w+) prompt=(\d+) cached=(\d+) thinking=\w+ effort=\w+ tokens=(\d+) sha=\w+ finish=(\w+) rounds=(\d+) accepted=(\d+)/(\d+)",
        )
        .unwrap()
    })
}

fn ended_re() -> &'static regex::Regex {
    ENDED_RE.get_or_init(|| {
        regex::Regex::new(
            r"\[tensorfold\] ended (chatcmpl-\w+) reason=(\S+) prompt=(\d+) tokens=(\d+) after=([\d.]+)s",
        )
        .unwrap()
    })
}
