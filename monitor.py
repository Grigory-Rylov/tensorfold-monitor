#!/usr/bin/env python3
"""TensorFold decode-speed monitor.

Scrapes TensorFold's Prometheus metrics + status JSON, derives live rates over a
sliding window, tails the container log over SSH for per-request numbers, keeps
everything in SQLite and serves a dashboard + JSON API on one port.

stdlib only (Python 3.12).
"""

import argparse
import json
import os
import re
import sqlite3
import subprocess
import threading
import time
import urllib.request
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

# --------------------------------------------------------------------------
# config
# --------------------------------------------------------------------------

CFG = {
    "TF_URL": os.environ.get("TF_URL", "http://192.168.1.213:8888"),
    "SSH_HOST": os.environ.get("SSH_HOST", "g@192.168.1.213"),
    "CONTAINER": os.environ.get("CONTAINER", "dsv41-1017-exl3-tf"),
    "PORT": int(os.environ.get("PORT", "8899")),
    "BIND": os.environ.get("BIND", "0.0.0.0"),
    "SAMPLE_HZ": float(os.environ.get("SAMPLE_HZ", "1")),
    "LOG_TAIL": os.environ.get("LOG_TAIL", "1") not in ("0", "false", ""),
    "DB_PATH": os.environ.get("DB_PATH", os.path.join(os.path.dirname(os.path.abspath(__file__)), "monitor.db")),
    "WINDOW_SECONDS": float(os.environ.get("WINDOW_SECONDS", "10")),
    "SAMPLES_RETENTION_DAYS": float(os.environ.get("SAMPLES_RETENTION_DAYS", "7")),
    "REQUESTS_RETENTION_DAYS": float(os.environ.get("REQUESTS_RETENTION_DAYS", "30")),
    "HTTP_TIMEOUT": float(os.environ.get("HTTP_TIMEOUT", "5")),
}

# --------------------------------------------------------------------------
# prometheus parsing
# --------------------------------------------------------------------------


def parse_prometheus(text):
    """name -> list of (labels_dict, value); unlabeled samples get {}."""
    out = {}
    for line in text.splitlines():
        if not line or line[0] == "#":
            continue
        sp = line.rfind(" ")
        if sp < 0:
            continue
        head, raw = line[:sp], line[sp + 1:]
        try:
            value = float(raw)
        except ValueError:
            continue
        if "{" in head:
            name, rest = head.split("{", 1)
            labels = {}
            for part in rest.rstrip("}").split(","):
                if "=" in part:
                    k, v = part.split("=", 1)
                    labels[k.strip()] = v.strip().strip('"')
        else:
            name, labels = head, {}
        out.setdefault(name, []).append((labels, value))
    return out


def metric(metrics, name):
    samples = metrics.get(name)
    return samples[0][1] if samples else None


def labeled(metrics, name):
    return metrics.get(name, [])


def hist_percentile(buckets, q):
    """buckets: [(le, cumulative_count)] ordered; q in (0,1). Returns seconds."""
    total = buckets[-1][1]
    if total <= 0:
        return None
    target = q * total
    prev_le, prev_c = 0.0, 0.0
    for le, c in buckets:
        if c >= target:
            if c == prev_c:
                return le
            frac = (target - prev_c) / (c - prev_c)
            if le == float("inf"):
                return prev_le
            return prev_le + frac * (le - prev_le)
        prev_le, prev_c = le, c
    return None


def ttft_buckets(metrics):
    buckets = []
    for labels, value in labeled(metrics, "tensorfold:time_to_first_token_seconds_bucket"):
        le = labels.get("le")
        if le is None:
            continue
        buckets.append((float("inf") if le == "+Inf" else float(le), value))
    buckets.sort(key=lambda b: b[0])
    return buckets


# --------------------------------------------------------------------------
# database
# --------------------------------------------------------------------------


SCHEMA = """
CREATE TABLE IF NOT EXISTS samples (
    ts REAL PRIMARY KEY,
    live_decode REAL,
    live_prefill REAL,
    running INTEGER,
    waiting INTEGER,
    gen_total REAL,
    rounds_total REAL,
    decode_seconds_sum REAL,
    mtp_drafted REAL,
    mtp_accepted REAL,
    tpot_sum REAL,
    tpot_count REAL,
    ttft_p50 REAL,
    ttft_p95 REAL,
    win_tps REAL,
    rounds_s REAL,
    tok_round REAL,
    acceptance REAL,
    tpot_mean REAL,
    kv_json TEXT,
    mem_active INTEGER,
    mem_peak INTEGER,
    pair_broken INTEGER
);
CREATE INDEX IF NOT EXISTS samples_ts ON samples(ts);
CREATE TABLE IF NOT EXISTS requests (
    ts REAL,
    id TEXT PRIMARY KEY,
    tokens INTEGER,
    rounds INTEGER,
    accepted INTEGER,
    drafted INTEGER,
    dur REAL,
    tok_s REAL,
    finish TEXT,
    interrupted INTEGER DEFAULT 0
);
CREATE INDEX IF NOT EXISTS requests_ts ON requests(ts);
"""

SAMPLE_COLUMNS = [
    "ts", "live_decode", "live_prefill", "running", "waiting", "gen_total",
    "rounds_total", "decode_seconds_sum", "mtp_drafted", "mtp_accepted",
    "tpot_sum", "tpot_count", "ttft_p50", "ttft_p95", "win_tps", "rounds_s",
    "tok_round", "acceptance", "tpot_mean", "kv_json", "mem_active",
    "mem_peak", "pair_broken",
]


class Store:
    def __init__(self, path):
        self.lock = threading.Lock()
        self.conn = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self.conn.executescript(SCHEMA)

    def add_sample(self, row):
        placeholders = ",".join("?" * len(SAMPLE_COLUMNS))
        with self.lock:
            self.conn.execute(
                "INSERT OR REPLACE INTO samples (%s) VALUES (%s)"
                % (",".join(SAMPLE_COLUMNS), placeholders),
                [row.get(c) for c in SAMPLE_COLUMNS],
            )

    def add_request(self, req):
        with self.lock:
            self.conn.execute(
                "INSERT OR IGNORE INTO requests "
                "(ts,id,tokens,rounds,accepted,drafted,dur,tok_s,finish,interrupted) "
                "VALUES (?,?,?,?,?,?,?,?,?,?)",
                (
                    req["ts"], req["id"], req["tokens"], req["rounds"],
                    req["accepted"], req["drafted"], req["dur"], req["tok_s"],
                    req["finish"], int(req["interrupted"]),
                ),
            )

    def history(self, seconds, step, max_points=1500):
        now = time.time()
        start = now - seconds
        cols = "ts,live_decode,win_tps,rounds_s,tok_round,acceptance,tpot_mean,ttft_p50,ttft_p95,running,waiting,kv_json,mem_active"
        with self.lock:
            rows = self.conn.execute(
                "SELECT %s FROM samples WHERE ts >= ? ORDER BY ts" % cols, (start,)
            ).fetchall()
        bucket = max(step, seconds / max_points)
        out = []
        cur = None
        for r in rows:
            b = int(r[0] / bucket)
            if cur is None or cur[0] != b:
                cur = [b, []]
                out.append(cur)
            cur[1].append(r)
        result = []
        for b, group in out:
            def avg(idx):
                vals = [g[idx] for g in group if g[idx] is not None]
                return sum(vals) / len(vals) if vals else None
            kv = {}
            for g in group:
                if g[11]:
                    try:
                        for k, v in json.loads(g[11]).items():
                            kv.setdefault(k, []).append(v)
                    except ValueError:
                        pass
            result.append({
                "ts": round(b * bucket, 3),
                "live_decode": avg(1),
                "win_tps": avg(2),
                "rounds_s": avg(3),
                "tok_round": avg(4),
                "acceptance": avg(5),
                "tpot_mean": avg(6),
                "ttft_p50": avg(7),
                "ttft_p95": avg(8),
                "running": avg(9),
                "waiting": avg(10),
                "kv": {k: round(sum(v) / len(v), 4) for k, v in kv.items()},
                "mem_active": avg(12),
            })
        return result

    def requests(self, limit):
        with self.lock:
            rows = self.conn.execute(
                "SELECT ts,id,tokens,rounds,accepted,drafted,dur,tok_s,finish,interrupted "
                "FROM requests ORDER BY ts DESC LIMIT ?", (limit,)
            ).fetchall()
        keys = ["ts", "id", "tokens", "rounds", "accepted", "drafted", "dur",
                "tok_s", "finish", "interrupted"]
        return [dict(zip(keys, r)) for r in rows]

    def prune(self):
        now = time.time()
        with self.lock:
            self.conn.execute(
                "DELETE FROM samples WHERE ts < ?",
                (now - CFG["SAMPLES_RETENTION_DAYS"] * 86400,),
            )
            self.conn.execute(
                "DELETE FROM requests WHERE ts < ?",
                (now - CFG["REQUESTS_RETENTION_DAYS"] * 86400,),
            )


# --------------------------------------------------------------------------
# scraper / derived rates
# --------------------------------------------------------------------------


class Monitor:
    def __init__(self, store):
        self.store = store
        self.window = deque()  # (ts, counters dict)
        self.latest = {}
        self.requests = deque(maxlen=200)
        self.lock = threading.Lock()
        self.log_state = {"connected": False, "last_line": None, "error": None}

    # -- one scrape -------------------------------------------------------
    def scrape(self):
        t0 = time.time()
        metrics = {}
        status = {}
        try:
            with urllib.request.urlopen(CFG["TF_URL"] + "/metrics", timeout=CFG["HTTP_TIMEOUT"]) as r:
                metrics = parse_prometheus(r.read().decode("utf-8", "replace"))
        except Exception as exc:  # noqa: BLE001 - scrape errors are expected
            with self.lock:
                self.latest = {"ts": t0, "error": "metrics: %s" % exc}
            return
        try:
            with urllib.request.urlopen(CFG["TF_URL"] + "/", timeout=CFG["HTTP_TIMEOUT"]) as r:
                status = json.load(r)
        except Exception as exc:  # noqa: BLE001
            status = {"_error": str(exc)}
        ts = t0

        live = status.get("live", {})
        memory = status.get("memory", {})
        kv = {}
        for labels, value in labeled(metrics, "tensorfold:kv_cache_usage_ratio"):
            kv[labels.get("pool", "?")] = value
        shard = {}
        for name in ("kv_shard_part_live", "kv_shard_part_free", "kv_shard_part_rows"):
            shard[name.replace("kv_shard_", "")] = {
                labels.get("part", "?"): value for labels, value in labeled(metrics, name)
            }

        counters = {
            "gen": metric(metrics, "tensorfold:generation_tokens_total") or 0.0,
            "rounds": metric(metrics, "tensorfold:decode_rounds_total") or 0.0,
            "decode_s": metric(metrics, "tensorfold:request_decode_seconds_sum") or 0.0,
            "drafted": metric(metrics, "tensorfold:mtp_drafted_total") or 0.0,
            "accepted": metric(metrics, "tensorfold:mtp_accepted_total") or 0.0,
            "tpot_sum": metric(metrics, "tensorfold:request_time_per_output_token_seconds_sum") or 0.0,
            "tpot_count": metric(metrics, "tensorfold:request_time_per_output_token_seconds_count") or 0.0,
        }

        buckets = ttft_buckets(metrics)
        ttft_p50 = hist_percentile(buckets, 0.50)
        ttft_p95 = hist_percentile(buckets, 0.95)

        self.window.append((ts, counters))
        while len(self.window) > 2 and self.window[0][0] < ts - CFG["WINDOW_SECONDS"] - 5:
            self.window.popleft()

        rates = self._derive(ts, counters)

        row = {
            "ts": ts,
            "live_decode": live.get("decode_tokens_per_second"),
            "live_prefill": live.get("prefill_tokens_per_second"),
            "running": metric(metrics, "tensorfold:requests_running"),
            "waiting": metric(metrics, "tensorfold:requests_waiting"),
            "gen_total": counters["gen"],
            "rounds_total": counters["rounds"],
            "decode_seconds_sum": counters["decode_s"],
            "mtp_drafted": counters["drafted"],
            "mtp_accepted": counters["accepted"],
            "tpot_sum": counters["tpot_sum"],
            "tpot_count": counters["tpot_count"],
            "ttft_p50": ttft_p50,
            "ttft_p95": ttft_p95,
            "kv_json": json.dumps(kv, sort_keys=True),
            "mem_active": memory.get("active"),
            "mem_peak": memory.get("peak"),
            "pair_broken": int(metric(metrics, "tensorfold:pair_broken") or 0),
        }
        row.update(rates)
        self.store.add_sample(row)

        now = {
            "ts": ts,
            "model": status.get("model"),
            "status": status.get("status"),
            "warming": status.get("warming"),
            "max_batch_size": status.get("max_batch_size"),
            "live": {
                "connections": live.get("connections"),
                "waiting": live.get("waiting"),
                "decode_tps": live.get("decode_tokens_per_second"),
                "prefill_tps": live.get("prefill_tokens_per_second"),
            },
            "derived": rates,
            "running": row["running"],
            "waiting": row["waiting"],
            "gen_running": metric(metrics, "tensorfold:generation_tokens_running"),
            "kv": kv,
            "kv_shard": shard,
            "memory": memory,
            "prompt_cache": status.get("prompt_cache", {}),
            "pair": {
                "broken": metric(metrics, "tensorfold:pair_broken"),
                "stalled": metric(metrics, "tensorfold:pair_stalled"),
                "failed": metric(metrics, "tensorfold:pair_failed"),
                "busy_ms": metric(metrics, "tensorfold:pair_busy_ms"),
                "stall_ms": metric(metrics, "tensorfold:pair_stall_ms"),
            },
            "counters": counters,
            "preemptions": metric(metrics, "tensorfold:preemptions_total"),
            "disconnections": metric(metrics, "tensorfold:client_disconnections_total"),
            "log": dict(self.log_state),
            "requests": list(self.requests)[:20],
            "error": None,
        }
        with self.lock:
            self.latest = now

    def _derive(self, ts, counters):
        """Rates over the sliding window (oldest sample at least WINDOW_SECONDS old)."""
        ref = None
        for cand_ts, cand in self.window:
            if ts - cand_ts >= CFG["WINDOW_SECONDS"]:
                ref = (cand_ts, cand)
        if ref is None:
            if len(self.window) > 1:
                ref = self.window[0]
            else:
                return {"win_tps": None, "rounds_s": None, "tok_round": None,
                        "acceptance": None, "tpot_mean": None}
        dt = ts - ref[0]
        if dt <= 0:
            return {"win_tps": None, "rounds_s": None, "tok_round": None,
                    "acceptance": None, "tpot_mean": None}
        d = {k: counters[k] - ref[1][k] for k in counters}
        return {
            "win_tps": d["gen"] / dt if d["gen"] >= 0 else None,
            "rounds_s": d["rounds"] / dt if d["rounds"] >= 0 else None,
            "tok_round": (d["gen"] / d["rounds"]) if d["rounds"] > 0 else None,
            "acceptance": (d["accepted"] / d["drafted"]) if d["drafted"] > 0 else None,
            "tpot_mean": (d["tpot_sum"] / d["tpot_count"]) if d["tpot_count"] > 0 else None,
        }

    def scraper_loop(self):
        period = 1.0 / CFG["SAMPLE_HZ"]
        while True:
            t0 = time.time()
            try:
                self.scrape()
            except Exception as exc:  # noqa: BLE001
                with self.lock:
                    self.latest = {"ts": t0, "error": "scrape: %s" % exc}
            time.sleep(max(0.0, period - (time.time() - t0)))

    # -- log tailer -------------------------------------------------------
    TS_RE = re.compile(r"^(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)\.(\d+)Z\s+(.*)$")
    CACHE_RE = re.compile(r"info: prompt cache: (\d+) tokens, resumed at (\d+), kept \d+")
    DONE_RE = re.compile(
        r"\[tensorfold\] done (chatcmpl-\w+) prompt=(\d+) cached=(\d+) thinking=\w+ "
        r"effort=\w+ tokens=(\d+) sha=\w+ finish=(\w+) rounds=(\d+) accepted=(\d+)/(\d+)"
    )
    ENDED_RE = re.compile(
        r"\[tensorfold\] ended (chatcmpl-\w+) reason=(\S+) prompt=(\d+) tokens=(\d+) after=([\d.]+)s"
    )

    @staticmethod
    def _ts_epoch(base, frac):
        import calendar
        return calendar.timegm(time.strptime(base, "%Y-%m-%dT%H:%M:%S")) + float("0." + frac)

    def tailer_loop(self):
        if not CFG["LOG_TAIL"]:
            self.log_state["error"] = "disabled"
            return
        seen = {}  # request id -> ts (bounded, ordered)
        pending = {}  # prompt tokens -> [timestamps]
        since = "1m"
        while True:
            cmd = [
                "ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=8",
                "-o", "ServerAliveInterval=15", "-o", "ServerAliveCountMax=3",
                CFG["SSH_HOST"], "docker", "logs", "-f", "--since", since, "-t",
                CFG["CONTAINER"],
            ]
            try:
                # stderr must be merged: TensorFold writes `info:` lines there and
                # the `done`/`ended` lines to stdout.
                proc = subprocess.Popen(
                    cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                    text=True, bufsize=1,
                )
                self.log_state.update(connected=True, error=None)
                for line in proc.stdout:
                    self._handle_log_line(line, seen, pending)
                code = proc.wait()
                self.log_state.update(connected=False, error="ssh exited %d" % code)
            except Exception as exc:  # noqa: BLE001
                self.log_state.update(connected=False, error=str(exc))
            since = "2m"
            time.sleep(5)

    def _handle_log_line(self, line, seen, pending):
        m = self.TS_RE.match(line)
        if not m:
            return
        ts = self._ts_epoch(m.group(1), m.group(2))
        rest = m.group(3)
        self.log_state["last_line"] = m.group(1)

        c = self.CACHE_RE.search(rest)
        if c:
            lst = pending.setdefault(int(c.group(1)), [])
            lst.append(ts)
            if len(lst) > 8:
                del lst[:-8]
            if len(pending) > 2000:
                cutoff = ts - 900
                for key in [k for k, v in pending.items() if not v or v[-1] < cutoff]:
                    del pending[key]
            return
        d = self.DONE_RE.search(rest)
        if d:
            rid = d.group(1)
            if rid in seen:
                return
            _remember(seen, rid, ts)
            prompt = int(d.group(2))
            tokens = int(d.group(4))
            finish = d.group(5)
            rounds = int(d.group(6))
            accepted = int(d.group(7))
            drafted = int(d.group(8))
            starts = [t for t in pending.get(prompt, []) if t <= ts and ts - t <= 900]
            dur = None
            if starts:
                start = max(starts)
                pending[prompt].remove(start)
                dur = ts - start
            req = {
                "ts": ts, "id": rid, "tokens": tokens, "rounds": rounds,
                "accepted": accepted, "drafted": drafted, "dur": dur,
                "tok_s": (tokens / dur) if dur and dur > 0 else None,
                "finish": finish, "interrupted": False,
            }
            self.store.add_request(req)
            with self.lock:
                self.requests.appendleft(req)
            return
        e = self.ENDED_RE.search(rest)
        if e:
            rid = e.group(1)
            if rid in seen:
                return
            _remember(seen, rid, ts)
            dur = float(e.group(5))
            tokens = int(e.group(4))
            req = {
                "ts": ts, "id": rid, "tokens": tokens, "rounds": None,
                "accepted": None, "drafted": None, "dur": dur,
                "tok_s": (tokens / dur) if dur > 0 else None,
                "finish": "client-left", "interrupted": True,
            }
            self.store.add_request(req)
            with self.lock:
                self.requests.appendleft(req)

    def prune_loop(self):
        while True:
            time.sleep(3600)
            try:
                self.store.prune()
            except Exception:  # noqa: BLE001
                pass


def _remember(seen, key, ts):
    seen[key] = ts
    if len(seen) > 5000:
        cutoff = ts - 86400
        for k in [k for k, v in seen.items() if v < cutoff]:
            del seen[k]


# --------------------------------------------------------------------------
# HTTP server
# --------------------------------------------------------------------------


class Handler(BaseHTTPRequestHandler):
    monitor = None
    store = None
    started = time.time()

    def log_message(self, fmt, *args):  # keep the console quiet
        pass

    def _send(self, code, body, ctype="application/json; charset=utf-8"):
        data = body.encode("utf-8") if isinstance(body, str) else body
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        u = urlparse(self.path)
        q = parse_qs(u.query)
        path = u.path
        if path in ("/", "/index.html"):
            return self._send(200, DASHBOARD_HTML, "text/html; charset=utf-8")
        if path == "/api/now":
            with self.monitor.lock:
                snap = dict(self.monitor.latest)
            return self._send(200, json.dumps(snap, default=str))
        if path == "/api/history":
            seconds = float(q.get("seconds", ["600"])[0])
            step = float(q.get("step", ["5"])[0])
            rows = self.store.history(seconds, step)
            return self._send(200, json.dumps({"seconds": seconds, "step": step, "points": rows}))
        if path == "/api/requests":
            limit = int(q.get("limit", ["50"])[0])
            return self._send(200, json.dumps({"requests": self.store.requests(limit)}))
        if path == "/api/stream":
            return self._stream()
        if path == "/metrics":
            return self._send(200, self._own_metrics(), "text/plain; version=0.0.4; charset=utf-8")
        if path == "/health":
            return self._send(200, json.dumps({"status": "ok"}))
        return self._send(404, json.dumps({"error": "unknown path %s" % path}))

    def _stream(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Connection", "keep-alive")
        self.end_headers()
        self.wfile.write(b"retry: 3000\n\n")
        try:
            while True:
                with self.monitor.lock:
                    snap = dict(self.monitor.latest)
                payload = json.dumps(snap, default=str)
                self.wfile.write(b"event: now\ndata: " + payload.encode() + b"\n\n")
                self.wfile.flush()
                time.sleep(1.0)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def _own_metrics(self):
        with self.monitor.lock:
            snap = dict(self.monitor.latest)
        d = snap.get("derived") or {}
        live = snap.get("live") or {}
        lines = [
            "# HELP tfmon_decode_tokens_per_second Live aggregate decode rate from TensorFold.",
            "# TYPE tfmon_decode_tokens_per_second gauge",
            "tfmon_decode_tokens_per_second %s" % _num(live.get("decode_tps")),
            "# HELP tfmon_decode_tokens_per_second_window Decode rate from counter deltas over the window.",
            "# TYPE tfmon_decode_tokens_per_second_window gauge",
            "tfmon_decode_tokens_per_second_window %s" % _num(d.get("win_tps")),
            "# HELP tfmon_decode_rounds_per_second Decode rounds per second over the window.",
            "# TYPE tfmon_decode_rounds_per_second gauge",
            "tfmon_decode_rounds_per_second %s" % _num(d.get("rounds_s")),
            "# HELP tfmon_tokens_per_round Generated tokens per decode round.",
            "# TYPE tfmon_tokens_per_round gauge",
            "tfmon_tokens_per_round %s" % _num(d.get("tok_round")),
            "# HELP tfmon_mtp_acceptance Speculative draft acceptance ratio.",
            "# TYPE tfmon_mtp_acceptance gauge",
            "tfmon_mtp_acceptance %s" % _num(d.get("acceptance")),
            "# HELP tfmon_requests_running Requests in prefill or decode.",
            "# TYPE tfmon_requests_running gauge",
            "tfmon_requests_running %s" % _num(snap.get("running")),
            "# HELP tfmon_requests_waiting Queued requests.",
            "# TYPE tfmon_requests_waiting gauge",
            "tfmon_requests_waiting %s" % _num(snap.get("waiting")),
            "# HELP tfmon_up Monitor scrape health.",
            "# TYPE tfmon_up gauge",
            "tfmon_up %s" % (0 if snap.get("error") else 1),
        ]
        for pool, ratio in (snap.get("kv") or {}).items():
            lines.append('tfmon_kv_cache_usage_ratio{pool="%s"} %s' % (pool, _num(ratio)))
        return "\n".join(lines) + "\n"


def _num(v):
    return "NaN" if v is None else repr(float(v))


# --------------------------------------------------------------------------
# dashboard
# --------------------------------------------------------------------------

DASHBOARD_HTML = r"""<!doctype html>
<html lang="ru"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>TensorFold monitor</title>
<style>
:root{--bg:#0b1016;--panel:#121a23;--line:#1f2b38;--fg:#d7e2ec;--muted:#7d8fa3;
--good:#3ddc97;--warn:#f5b942;--bad:#ff5d5d;--accent:#5ac8fa}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--fg);font:14px/1.45 ui-monospace,SFMono-Regular,Menlo,monospace}
header{display:flex;align-items:baseline;gap:16px;padding:14px 20px;border-bottom:1px solid var(--line)}
header h1{font-size:16px;margin:0;letter-spacing:.04em}
header .sub{color:var(--muted)}
main{padding:16px 20px;display:grid;gap:14px}
.cards{display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:10px}
.card{background:var(--panel);border:1px solid var(--line);border-radius:8px;padding:10px 12px}
.card .k{color:var(--muted);font-size:11px;text-transform:uppercase;letter-spacing:.08em}
.card .v{font-size:24px;margin-top:4px;font-variant-numeric:tabular-nums}
.card .v small{font-size:12px;color:var(--muted)}
.good{color:var(--good)}.warn{color:var(--warn)}.bad{color:var(--bad)}
.charts{display:grid;grid-template-columns:repeat(auto-fit,minmax(420px,1fr));gap:10px}
.chart{background:var(--panel);border:1px solid var(--line);border-radius:8px;padding:10px 12px}
.chart h3{margin:0 0 6px;font-size:12px;color:var(--muted);font-weight:600;text-transform:uppercase;letter-spacing:.08em}
.chart svg{width:100%;height:150px;display:block}
.controls{display:flex;gap:8px;align-items:center}
.controls button{background:var(--panel);color:var(--fg);border:1px solid var(--line);border-radius:6px;padding:4px 10px;cursor:pointer}
.controls button.on{border-color:var(--accent);color:var(--accent)}
table{width:100%;border-collapse:collapse;font-variant-numeric:tabular-nums}
th,td{padding:5px 8px;border-bottom:1px solid var(--line);text-align:right;white-space:nowrap}
th:first-child,td:first-child{text-align:left}
th{color:var(--muted);font-weight:600;font-size:11px;text-transform:uppercase;letter-spacing:.06em}
.panel{background:var(--panel);border:1px solid var(--line);border-radius:8px;padding:10px 12px;overflow:auto}
.panel h3{margin:0 0 8px;font-size:12px;color:var(--muted);text-transform:uppercase;letter-spacing:.08em}
.legend{display:flex;gap:12px;color:var(--muted);font-size:11px}
.dot{display:inline-block;width:8px;height:8px;border-radius:50%;margin-right:4px}
</style></head><body>
<header><h1>tensorfold monitor</h1><span class="sub" id="model">—</span>
<div class="controls" style="margin-left:auto">
<button data-win="300">5 мин</button><button data-win="3600" class="on">1 ч</button>
<span class="sub" id="conn">—</span></div></header>
<main>
<div class="cards" id="cards"></div>
<div class="charts" id="charts"></div>
<div class="panel"><h3>Последние запросы (из лога хоста)</h3>
<table><thead><tr><th>время</th><th>id</th><th>токены</th><th>раунды</th><th>accept</th><th>длит.</th><th>tok/s</th><th>finish</th></tr></thead>
<tbody id="reqs"></tbody></table></div>
</main>
<script>
const $=s=>document.querySelector(s);
let win=3600, snap=null;
const fmt=(v,d=1)=>v==null?'—':(+v).toFixed(d);
const cls=(v,good,warn)=>v==null?'':v>=good?'good':v>=warn?'warn':'bad';

function cards(s){
  const d=s.derived||{}, live=s.live||{};
  const kv=Object.values(s.kv||{}), kvmax=kv.length?Math.max(...kv):null;
  const mem=(s.memory||{}).active, peak=(s.memory||{}).peak;
  const items=[
    ['decode tok/s (live)',fmt(live.decode_tps),cls(live.decode_tps,60,25)],
    ['decode tok/s (10s)',fmt(d.win_tps),cls(d.win_tps,40,15)],
    ['running / waiting',`${fmt(s.running,0)} / ${fmt(s.waiting,0)}`,(s.waiting>0?'warn':'good')],
    ['tokens / round',fmt(d.tok_round,2),''],
    ['acceptance',fmt(d.acceptance,3),cls(d.acceptance,.5,.3)],
    ['KV max',kvmax==null?'—':fmt(kvmax*100,1)+'%',kvmax==null?'':kvmax>.9?'bad':kvmax>.7?'warn':'good'],
    ['mem active',mem==null?'—':fmt(mem/2**30,1)+' GiB',''],
    ['mem peak',peak==null?'—':fmt(peak/2**30,1)+' GiB',''],
    ['pair',s.pair&&(s.pair.broken||s.pair.stalled)?'broken':'healthy',s.pair&&(s.pair.broken||s.pair.stalled)?'bad':'good'],
  ];
  $('#cards').innerHTML=items.map(([k,v,c])=>`<div class="card"><div class="k">${k}</div><div class="v ${c}">${v}</div></div>`).join('');
  $('#model').textContent=s.model||'—';
  $('#conn').textContent=s.log?(s.log.connected?'log: ssh ok':'log: '+(s.log.error||'down')):'';
}

const CHARTS=[
 {id:'decode',title:'decode tok/s',keys:[['live_decode','#5ac8fa'],['win_tps','#3ddc97']]},
 {id:'rounds',title:'rounds/s и tokens/round',keys:[['rounds_s','#f5b942'],['tok_round','#c792ea']]},
 {id:'accept',title:'acceptance',keys:[['acceptance','#3ddc97']]},
 {id:'ttft',title:'TTFT p50 / p95, s',keys:[['ttft_p50','#5ac8fa'],['ttft_p95','#ff5d5d']]},
 {id:'load',title:'running / waiting',keys:[['running','#5ac8fa'],['waiting','#f5b942']]},
 {id:'kv',title:'KV usage по пулам',keys:[['kv0','#3ddc97'],['kv1','#f5b942'],['kv2','#c792ea'],['kv3','#ff5d5d']]},
];
function line(points,key,color,w,h,lo,hi){
  const n=points.length; if(!n) return '';
  const xs=i=>n===1?0:i/(n-1)*w;
  const ys=v=>h-(v-lo)/(hi-lo||1)*h;
  let path='',started=false;
  points.forEach((p,i)=>{const v=p[key]; if(v==null){started=false;return;}
    path+=(started?'L':'M')+xs(i).toFixed(1)+','+ys(v).toFixed(1); started=true;});
  return `<path d="${path}" fill="none" stroke="${color}" stroke-width="1.6"/>`;
}
function render(hist){
  const pts=hist.points.map(p=>{const q={...p}; Object.entries(p.kv||{}).forEach(([k,v])=>q['kv'+k]=v); return q;});
  $('#charts').innerHTML=CHARTS.map(c=>{
    const vals=[]; pts.forEach(p=>c.keys.forEach(([k])=>p[k]!=null&&vals.push(p[k])));
    let lo=Math.min(...vals),hi=Math.max(...vals);
    if(!vals.length){lo=0;hi=1;} if(lo===hi){hi=lo+1;}
    lo=Math.max(0,lo-(hi-lo)*.1);
    const w=600,h=130;
    const grid=[0,.25,.5,.75,1].map(f=>`<line x1="0" x2="${w}" y1="${h*f}" y2="${h*f}" stroke="#1f2b38" stroke-width="1"/>`).join('');
    const paths=c.keys.map(([k,col])=>line(pts,k,col,w,h,lo,hi)).join('');
    const legend=c.keys.map(([k,col])=>`<span><i class="dot" style="background:${col}"></i>${k}</span>`).join('');
    return `<div class="chart"><h3>${c.title} <span style="float:right;color:#7d8fa3">${fmt(hi,2)}</span></h3>
    <svg viewBox="0 0 ${w} ${h}" preserveAspectRatio="none">${grid}${paths}</svg><div class="legend">${legend}</div></div>`;
  }).join('');
}
async function loadHistory(){
  const r=await fetch(`/api/history?seconds=${win}&step=${Math.max(1,win/600)}`);
  render(await r.json());
}
async function loadRequests(){
  const r=await fetch('/api/requests?limit=40');
  const d=await r.json();
  $('#reqs').innerHTML=d.requests.map(q=>`<tr><td>${new Date(q.ts*1000).toLocaleTimeString()}</td>
  <td>${q.id.slice(9,17)}</td><td>${q.tokens}</td><td>${q.rounds??'—'}</td>
  <td>${q.drafted?fmt(q.accepted/q.drafted,3):'—'}</td><td>${q.dur?fmt(q.dur,1)+'s':'—'}</td>
  <td class="${cls(q.tok_s,40,20)}">${fmt(q.tok_s)}</td><td>${q.finish}</td></tr>`).join('');
}
function connect(){
  const es=new EventSource('/api/stream');
  es.addEventListener('now',e=>{snap=JSON.parse(e.data);cards(snap);});
  es.onerror=()=>{es.close();setTimeout(connect,3000);};
}
document.querySelectorAll('[data-win]').forEach(b=>b.onclick=()=>{
  win=+b.dataset.win; document.querySelectorAll('[data-win]').forEach(x=>x.classList.toggle('on',x===b)); loadHistory();
});
connect(); loadHistory(); loadRequests();
setInterval(loadHistory,5000); setInterval(loadRequests,5000);
</script></body></html>
"""


# --------------------------------------------------------------------------
# main
# --------------------------------------------------------------------------


def main():
    ap = argparse.ArgumentParser(description="TensorFold decode-speed monitor")
    ap.add_argument("--port", type=int, default=CFG["PORT"])
    ap.add_argument("--bind", default=CFG["BIND"])
    ap.add_argument("--tf-url", default=CFG["TF_URL"])
    ap.add_argument("--ssh-host", default=CFG["SSH_HOST"])
    ap.add_argument("--container", default=CFG["CONTAINER"])
    ap.add_argument("--db", default=CFG["DB_PATH"])
    ap.add_argument("--sample-hz", type=float, default=CFG["SAMPLE_HZ"])
    ap.add_argument("--no-log-tail", action="store_true")
    args = ap.parse_args()

    CFG.update({
        "PORT": args.port, "BIND": args.bind, "TF_URL": args.tf_url,
        "SSH_HOST": args.ssh_host, "CONTAINER": args.container,
        "DB_PATH": args.db, "SAMPLE_HZ": args.sample_hz,
        "LOG_TAIL": CFG["LOG_TAIL"] and not args.no_log_tail,
    })

    store = Store(CFG["DB_PATH"])
    mon = Monitor(store)
    Handler.monitor = mon
    Handler.store = store

    threading.Thread(target=mon.scraper_loop, daemon=True).start()
    threading.Thread(target=mon.tailer_loop, daemon=True).start()
    threading.Thread(target=mon.prune_loop, daemon=True).start()

    server = ThreadingHTTPServer((CFG["BIND"], CFG["PORT"]), Handler)
    print("tensorfold-monitor on http://%s:%d/ -> %s" % (CFG["BIND"], CFG["PORT"], CFG["TF_URL"]), flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
