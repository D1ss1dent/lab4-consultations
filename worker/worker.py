import http.client
import json
import math
import os
import random
import signal
import socket
import sys
import threading
import time
import urllib.parse

import psycopg
from slice_proc import process_slice
from psycopg.conninfo import make_conninfo
from prometheus_client import Counter, Gauge, Histogram, disable_created_metrics, start_http_server

WORKER_ID = os.getenv("WORKER_ID") or socket.gethostname()
DB_DSN = make_conninfo(
    host=os.getenv("DB_HOST", "localhost"),
    port=os.getenv("DB_PORT", "5432"),
    dbname=os.getenv("DB_NAME", "consultations"),
    user=os.getenv("DB_USER", "app"),
    password=os.getenv("DB_PASSWORD", ""),
    connect_timeout=5,
    application_name=f"worker:{WORKER_ID}",
)
WEB_URL = os.getenv("WEB_URL", "http://web:8000")
LEASE = float(os.getenv("LEASE_SECONDS", "5"))
HEARTBEAT = os.getenv("HEARTBEAT", "1") == "1"
POLL = float(os.getenv("POLL_MS", "10")) / 1000.0
FAIL_RATE = float(os.getenv("FAIL_RATE", "0"))
CLAIM_MODE = os.getenv("CLAIM_MODE", "skip")
RESULT_MODE = os.getenv("RESULT_MODE", "upsert")
BATCH = max(1, int(os.getenv("BATCH", "1")))
SLICE = int(os.getenv("SLICE_SIZE", "256"))
Q_LO = float(os.getenv("Q_LO", "0.05"))
Q_HI = float(os.getenv("Q_HI", "0.95"))
STOP_TIMEOUT = float(os.getenv("STOP_TIMEOUT", "25"))
METRICS_PORT = int(os.getenv("METRICS_PORT", "9100"))

disable_created_metrics()
TASKS = Counter("worker_tasks_total", "Задачі воркера за результатом", ["result"])
CLAIMS = Counter("worker_claims_total", "Спроби захоплення за результатом", ["result"])
RETURNED = Counter("worker_tasks_returned_total", "Задачі, повернуті в чергу під час зупинки")
DURATION = Histogram(
    "worker_task_duration_seconds", "Тривалість кроків задачі, с", ["step"],
    buckets=(0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0))
IN_FLIGHT = Gauge("worker_tasks_in_flight", "Задачі, захоплені воркером")

stop = threading.Event()
stop_deadline = [math.inf]
held_lock = threading.Lock()
held = {}


def log(event, **kw):
    rec = {"ts": round(time.time(), 3), "worker": WORKER_ID, "ev": event}
    rec.update(kw)
    print(json.dumps(rec, ensure_ascii=False), flush=True)


class Lost(Exception):
    pass


class Web:
    def __init__(self, url):
        u = urllib.parse.urlparse(url)
        self.host, self.port = u.hostname, u.port or 80
        self.conn = None

    def get(self, path):
        for attempt in (1, 2):
            if self.conn is None:
                self.conn = http.client.HTTPConnection(self.host, self.port, timeout=10)
            try:
                self.conn.request("GET", path)
                resp = self.conn.getresponse()
                body = resp.read()
                return resp.status, body
            except (http.client.HTTPException, OSError):
                self.conn.close()
                self.conn = None
                if attempt == 2:
                    raise


def connect():
    while not stop.is_set():
        try:
            return psycopg.connect(DB_DSN, autocommit=True)
        except psycopg.OperationalError as exc:
            log("db_connect_error", error=str(exc).strip()[:200])
            time.sleep(1)
    return None


CLAIM_SQL = """
UPDATE tasks SET status = 'running', worker_id = %(w)s, token = token + 1,
    lease_until = CASE WHEN %(lease)s > 0 THEN now() + make_interval(secs => %(lease)s) END,
    attempts = attempts + 1, started_at = now()
WHERE id IN (SELECT id FROM tasks WHERE status = 'queued'
             ORDER BY created_at LIMIT %(b)s FOR UPDATE{skip})
RETURNING id, record_id, seed, token, attempts
"""


def claim(conn):
    if CLAIM_MODE == "naive":
        rows = conn.execute(
            "SELECT id, record_id, seed FROM tasks WHERE status = 'queued' ORDER BY created_at LIMIT %s",
            (BATCH,)).fetchall()
        tasks = []
        for tid, rid, seed in rows:
            tok, att = conn.execute(
                """UPDATE tasks SET status = 'running', worker_id = %s, token = token + 1,
                       attempts = attempts + 1, started_at = now()
                   WHERE id = %s RETURNING token, attempts""", (WORKER_ID, tid)).fetchone()
            tasks.append({"id": tid, "record_id": rid, "seed": seed, "token": tok, "attempts": att})
        return tasks
    sql = CLAIM_SQL.format(skip=" SKIP LOCKED" if CLAIM_MODE == "skip" else "")
    rows = conn.execute(sql, {"w": WORKER_ID, "lease": LEASE, "b": BATCH}).fetchall()
    rows.sort(key=lambda r: r[0])
    return [{"id": r[0], "record_id": r[1], "seed": r[2], "token": r[3], "attempts": r[4]} for r in rows]


def store(conn, task, result):
    with conn.transaction():
        if RESULT_MODE == "insert":
            conn.execute(
                "INSERT INTO task_results (task_id, token, worker_id, result) VALUES (%s, %s, %s, %s)",
                (task["id"], task["token"], WORKER_ID, json.dumps(result)))
            cur = conn.execute("UPDATE tasks SET status = 'done', finished_at = now() WHERE id = %s",
                               (task["id"],))
        else:
            conn.execute(
                """INSERT INTO task_results (task_id, token, worker_id, result) VALUES (%s, %s, %s, %s)
                   ON CONFLICT (task_id) DO NOTHING""",
                (task["id"], task["token"], WORKER_ID, json.dumps(result)))
            cur = conn.execute(
                "UPDATE tasks SET status = 'done', finished_at = now() WHERE id = %s AND token = %s",
                (task["id"], task["token"]))
        if cur.rowcount == 0:
            raise Lost("store")


def return_task(conn, task):
    row = conn.execute(
        """WITH r AS (UPDATE tasks SET status = 'queued', worker_id = NULL, lease_until = NULL
                      WHERE id = %s AND token = %s AND status = 'running' RETURNING id, token)
           INSERT INTO task_events (task_id, event, worker_id, token)
           SELECT id, 'returned', %s, token FROM r RETURNING task_id""",
        (task["id"], task["token"], WORKER_ID)).fetchone()
    if row:
        RETURNED.inc()
        log("returned", task=task["id"], token=task["token"])
    return bool(row)


def heartbeat_loop():
    conn = None
    period = max(0.2, LEASE / 3.0)
    while True:
        time.sleep(0.2 if stop.is_set() else period)
        if stop.is_set() and time.time() > stop_deadline[0]:
            try:
                conn = conn or connect()
                with held_lock:
                    items = list(held.values())
                for t in items:
                    return_task(conn, t)
            except Exception as exc:
                log("return_error", error=str(exc)[:200])
            log("exit", code=0, reason="stop timeout")
            os._exit(0)
        if stop.is_set() or not (HEARTBEAT and LEASE > 0):
            continue
        with held_lock:
            items = list(held.values())
        if not items:
            continue
        try:
            if conn is None or conn.closed:
                conn = connect()
            for t in items:
                cur = conn.execute(
                    "UPDATE tasks SET lease_until = now() + make_interval(secs => %s) WHERE id = %s AND token = %s",
                    (LEASE, t["id"], t["token"]))
                if cur.rowcount == 0:
                    t["lost"] = True
                    log("lost", task=t["id"], token=t["token"], step="heartbeat",
                        message="heartbeat: 0 rows updated, task belongs to another worker")
        except Exception as exc:
            log("heartbeat_error", error=str(exc)[:200])
            try:
                conn.close()
            except Exception:
                pass
            conn = None


def run_task(conn, web, task):
    t0 = time.perf_counter()
    status, body = web.get(f"/consultations/{task['record_id']}")
    if status != 200:
        raise RuntimeError(f"web returned {status}")
    t1 = time.perf_counter()
    result = process_slice(task["seed"], SLICE, Q_LO, Q_HI)
    t2 = time.perf_counter()
    if FAIL_RATE > 0 and random.random() < FAIL_RATE:
        log("crash", task=task["id"], token=task["token"])
        os._exit(1)
    if task.get("lost"):
        raise Lost("lease")
    store(conn, task, result)
    t3 = time.perf_counter()
    DURATION.labels("fetch").observe(t1 - t0)
    DURATION.labels("process").observe(t2 - t1)
    DURATION.labels("store").observe(t3 - t2)
    return {"fetch": round(t1 - t0, 5), "process": round(t2 - t1, 5), "store": round(t3 - t2, 5)}


def on_sigterm(signum, frame):
    if not stop.is_set():
        stop_deadline[0] = time.time() + STOP_TIMEOUT
        stop.set()
        log("sigterm", held=len(held))


def main():
    signal.signal(signal.SIGTERM, on_sigterm)
    signal.signal(signal.SIGINT, on_sigterm)
    start_http_server(METRICS_PORT)
    log("start", claim=CLAIM_MODE, result=RESULT_MODE, batch=BATCH, poll_ms=POLL * 1000,
        lease=LEASE, heartbeat=HEARTBEAT, fail_rate=FAIL_RATE, slice=SLICE, q=[Q_LO, Q_HI])
    threading.Thread(target=heartbeat_loop, daemon=True).start()
    web = Web(WEB_URL)
    conn = connect()
    while not stop.is_set():
        try:
            if conn is None or conn.closed:
                conn = connect()
                if conn is None:
                    break
            t0 = time.perf_counter()
            batch = claim(conn)
            DURATION.labels("claim").observe(time.perf_counter() - t0)
        except psycopg.Error as exc:
            log("db_error", step="claim", error=str(exc).strip()[:200])
            try:
                conn.close()
            except Exception:
                pass
            conn = None
            time.sleep(0.5)
            continue
        if not batch:
            CLAIMS.labels("empty").inc()
            time.sleep(POLL)
            continue
        CLAIMS.labels("task").inc()
        with held_lock:
            for t in batch:
                held[t["id"]] = t
        IN_FLIGHT.set(len(batch))
        for i, task in enumerate(batch):
            if stop.is_set() and i > 0:
                for rest in batch[i:]:
                    try:
                        return_task(conn, rest)
                    except Exception as exc:
                        log("return_error", task=rest["id"], error=str(exc)[:200])
                    with held_lock:
                        held.pop(rest["id"], None)
                break
            log("claim", task=task["id"], token=task["token"], attempts=task["attempts"])
            try:
                steps = run_task(conn, web, task)
                TASKS.labels("done").inc()
                log("done", task=task["id"], token=task["token"], attempts=task["attempts"], **steps)
            except Lost as exc:
                TASKS.labels("lost").inc()
                msg = ("store: 0 rows updated, task belongs to another worker" if str(exc) == "store"
                       else "lease lost, result not stored")
                log("lost", task=task["id"], token=task["token"], step=str(exc), message=msg)
            except psycopg.Error as exc:
                TASKS.labels("failed").inc()
                log("failed", task=task["id"], token=task["token"], error=str(exc).strip()[:200])
                try:
                    conn.close()
                except Exception:
                    pass
                conn = connect()
            except Exception as exc:
                TASKS.labels("failed").inc()
                log("failed", task=task["id"], token=task["token"], error=f"{type(exc).__name__}: {exc}"[:200])
            with held_lock:
                held.pop(task["id"], None)
            IN_FLIGHT.set(len(held))
    log("exit", code=0, reason="sigterm" if stop.is_set() else "end")
    sys.exit(0)


if __name__ == "__main__":
    main()
