use anyhow::Result;
use rusqlite::{params, Connection};
use std::collections::BTreeMap;
use std::sync::Mutex;

pub const SAMPLE_COLUMNS: &[&str] = &[
    "ts", "live_decode", "live_prefill", "running", "waiting", "gen_total", "rounds_total",
    "decode_seconds_sum", "mtp_drafted", "mtp_accepted", "tpot_sum", "tpot_count", "ttft_p50",
    "ttft_p95", "win_tps", "rounds_s", "acceptance", "tpot_mean", "kv_json", "mem_active",
    "mem_peak", "pair_broken",
];

const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS samples (
    ts REAL PRIMARY KEY,
    live_decode REAL, live_prefill REAL, running INTEGER, waiting INTEGER,
    gen_total REAL, rounds_total REAL, decode_seconds_sum REAL,
    mtp_drafted REAL, mtp_accepted REAL, tpot_sum REAL, tpot_count REAL,
    ttft_p50 REAL, ttft_p95 REAL, win_tps REAL, rounds_s REAL,
    acceptance REAL, tpot_mean REAL, kv_json TEXT,
    mem_active INTEGER, mem_peak INTEGER, pair_broken INTEGER
);
CREATE INDEX IF NOT EXISTS samples_ts ON samples(ts);
"#;

pub struct SampleRow {
    pub ts: f64,
    pub live_decode: Option<f64>,
    pub live_prefill: Option<f64>,
    pub running: Option<f64>,
    pub waiting: Option<f64>,
    pub gen_total: f64,
    pub rounds_total: f64,
    pub decode_seconds_sum: f64,
    pub mtp_drafted: f64,
    pub mtp_accepted: f64,
    pub tpot_sum: f64,
    pub tpot_count: f64,
    pub ttft_p50: Option<f64>,
    pub ttft_p95: Option<f64>,
    pub win_tps: Option<f64>,
    pub rounds_s: Option<f64>,
    pub acceptance: Option<f64>,
    pub tpot_mean: Option<f64>,
    pub kv_json: String,
    pub mem_active: Option<i64>,
    pub mem_peak: Option<i64>,
    pub pair_broken: i64,
}

#[derive(serde::Serialize)]
pub struct HistoryPoint {
    pub ts: f64,
    pub live_decode: Option<f64>,
    pub live_prefill: Option<f64>,
    pub win_tps: Option<f64>,
    pub rounds_s: Option<f64>,
    pub acceptance: Option<f64>,
    pub tpot_mean: Option<f64>,
    pub ttft_p50: Option<f64>,
    pub ttft_p95: Option<f64>,
    pub running: Option<f64>,
    pub waiting: Option<f64>,
    pub kv: BTreeMap<String, f64>,
    pub mem_active: Option<f64>,
}

pub struct Store {
    conn: Mutex<Connection>,
}

impl Store {
    pub fn open(path: &std::path::Path) -> Result<Store> {
        let conn = Connection::open(path)?;
        conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;")?;
        conn.execute_batch(SCHEMA)?;
        Ok(Store {
            conn: Mutex::new(conn),
        })
    }

    pub fn add_sample(&self, r: &SampleRow) -> Result<()> {
        let sql = format!(
            "INSERT OR REPLACE INTO samples ({}) VALUES ({})",
            SAMPLE_COLUMNS.join(","),
            vec!["?"; SAMPLE_COLUMNS.len()].join(",")
        );
        let conn = self.conn.lock().unwrap();
        conn.execute(
            &sql,
            params![
                r.ts, r.live_decode, r.live_prefill, r.running, r.waiting, r.gen_total,
                r.rounds_total, r.decode_seconds_sum, r.mtp_drafted, r.mtp_accepted,
                r.tpot_sum, r.tpot_count, r.ttft_p50, r.ttft_p95, r.win_tps, r.rounds_s,
                r.acceptance, r.tpot_mean, r.kv_json, r.mem_active, r.mem_peak, r.pair_broken
            ],
        )?;
        Ok(())
    }

    pub fn history(&self, seconds: f64, step: f64) -> Result<Vec<HistoryPoint>> {
        let now = crate::now_epoch();
        let start = now - seconds;
        let bucket = step.max(seconds / 1500.0);
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT ts,live_decode,live_prefill,win_tps,rounds_s,acceptance,tpot_mean,\
             ttft_p50,ttft_p95,running,waiting,kv_json,mem_active \
             FROM samples WHERE ts >= ? ORDER BY ts",
        )?;
        let rows = stmt.query_map(params![start], |row| {
            Ok((
                row.get::<_, f64>(0)?,
                row.get::<_, Option<f64>>(1)?,
                row.get::<_, Option<f64>>(2)?,
                row.get::<_, Option<f64>>(3)?,
                row.get::<_, Option<f64>>(4)?,
                row.get::<_, Option<f64>>(5)?,
                row.get::<_, Option<f64>>(6)?,
                row.get::<_, Option<f64>>(7)?,
                row.get::<_, Option<f64>>(8)?,
                row.get::<_, Option<f64>>(9)?,
                row.get::<_, Option<f64>>(10)?,
                row.get::<_, Option<String>>(11)?,
                row.get::<_, Option<f64>>(12)?,
            ))
        })?;

        struct Acc {
            bucket: i64,
            count: usize,
            live: f64,
            prefill: f64,
            win: f64,
            rounds: f64,
            accept: f64,
            tpot: f64,
            p50: f64,
            p95: f64,
            running: f64,
            waiting: f64,
            mem: f64,
            kv: BTreeMap<String, (f64, usize)>,
        }
        let mut accs: Vec<Acc> = Vec::new();
        let mut cur: Option<Acc> = None;
        for row in rows {
            let (
                ts,
                live,
                prefill,
                win,
                rounds,
                accept,
                tpot,
                p50,
                p95,
                running,
                waiting,
                kv_json,
                mem,
            ) = row?;
            let b = (ts / bucket).floor() as i64;
            if cur.as_ref().map(|a| a.bucket) != Some(b) {
                if let Some(a) = cur.take() {
                    accs.push(a);
                }
                cur = Some(Acc {
                    bucket: b,
                    count: 0,
                    live: 0.0,
                    prefill: 0.0,
                    win: 0.0,
                    rounds: 0.0,
                    accept: 0.0,
                    tpot: 0.0,
                    p50: 0.0,
                    p95: 0.0,
                    running: 0.0,
                    waiting: 0.0,
                    mem: 0.0,
                    kv: BTreeMap::new(),
                });
            }
            let a = cur.as_mut().unwrap();
            a.count += 1;
            macro_rules! add {
                ($field:ident, $v:expr) => {
                    if let Some(v) = $v {
                        a.$field += v;
                    }
                };
            }
            add!(live, live);
            add!(prefill, prefill);
            add!(win, win);
            add!(rounds, rounds);
            add!(accept, accept);
            add!(tpot, tpot);
            add!(p50, p50);
            add!(p95, p95);
            add!(running, running);
            add!(waiting, waiting);
            add!(mem, mem);
            if let Some(text) = kv_json {
                if let Ok(map) = serde_json::from_str::<BTreeMap<String, f64>>(&text) {
                    for (k, v) in map {
                        let e = a.kv.entry(k).or_insert((0.0, 0));
                        e.0 += v;
                        e.1 += 1;
                    }
                }
            }
        }
        if let Some(a) = cur {
            accs.push(a);
        }

        Ok(accs
            .into_iter()
            .map(|a| {
                let n = a.count as f64;
                HistoryPoint {
                    ts: a.bucket as f64 * bucket,
                    live_decode: Some(a.live / n),
                    live_prefill: Some(a.prefill / n),
                    win_tps: Some(a.win / n),
                    rounds_s: Some(a.rounds / n),
                    acceptance: Some(a.accept / n),
                    tpot_mean: Some(a.tpot / n),
                    ttft_p50: Some(a.p50 / n),
                    ttft_p95: Some(a.p95 / n),
                    running: Some(a.running / n),
                    waiting: Some(a.waiting / n),
                    kv: a
                        .kv
                        .into_iter()
                        .map(|(k, (sum, c))| (k, sum / c as f64))
                        .collect(),
                    mem_active: Some(a.mem / n),
                }
            })
            .collect())
    }

    pub fn prune(&self, samples_days: f64) -> Result<()> {
        let now = crate::now_epoch();
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "DELETE FROM samples WHERE ts < ?",
            params![now - samples_days * 86400.0],
        )?;
        Ok(())
    }
}
