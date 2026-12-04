import argparse
import json
import math
import os
import statistics
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
OUT = os.path.join(ROOT, "results", "lab4")
LOADGEN = os.path.join(ROOT, "loadgen", "loadgen.py")
WEB = os.getenv("WEB_URL", "http://127.0.0.1:8080")
PROM = os.getenv("PROM_URL", "http://127.0.0.1:9090")
NS = "lab4"
R = 5
POLL_MS = 10
LEASE = 5
DEFAULT_ENV = {"CLAIM_MODE": "skip", "RESULT_MODE": "upsert", "LEASE_SECONDS": str(LEASE), "HEARTBEAT": "1",
               "POLL_MS": str(POLL_MS), "FAIL_RATE": "0", "BATCH": "1"}

sys.path.insert(0, os.path.join(ROOT, "worker"))


def read_env():
    env = {}
    path = os.path.join(ROOT, ".env")
    if os.path.exists(path):
        for line in open(path, encoding="utf-8"):
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                env[k.strip()] = v.strip().strip('"').strip("'")
    return env


ENV = read_env()
DB_USER = ENV.get("POSTGRES_USER", "app")
DB_NAME = ENV.get("POSTGRES_DB", "consultations")


def sh(args, check=True, quiet=True, timeout=None):
    if not quiet:
        print(">>>", " ".join(args), flush=True)
    r = subprocess.run(args, cwd=ROOT, text=True, encoding="utf-8", errors="replace",
                       capture_output=True, timeout=timeout)
    if check and r.returncode != 0:
        print(r.stdout, r.stderr, file=sys.stderr)
        sys.exit(f"команда завершилась з кодом {r.returncode}: {' '.join(args)}")
    return r


def kubectl(*args, check=True, quiet=True, timeout=None):
    return sh(["kubectl", "-n", NS, *args], check=check, quiet=quiet, timeout=timeout)


def psql(query):
    r = kubectl("exec", "db-0", "-c", "postgres", "--", "psql", "-U", DB_USER, "-d", DB_NAME,
                "-At", "-v", "ON_ERROR_STOP=1", "-c", query)
    return r.stdout.strip()


def sqlj(query):
    out = psql(f"SELECT coalesce(json_agg(q_), '[]'::json) FROM ({query}) q_")
    return json.loads(out or "[]")


def sql1(query):
    out = psql(query)
    return out.splitlines()[0] if out else None


def http(method, url, timeout=10):
    req = urllib.request.Request(url, method=method, data=b"" if method == "POST" else None)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, dict(r.headers), r.read()
    except urllib.error.HTTPError as e:
        return e.code, dict(e.headers), e.read()


def stats():
    st, _, body = http("GET", f"{WEB}/admin/db-stats")
    if st != 200:
        raise RuntimeError(f"db-stats {st}")
    d = json.loads(body)
    d["host_time"] = time.time()
    return d


def prom(api, **params):
    url = f"{PROM}/api/v1/{api}?" + urllib.parse.urlencode(params)
    st, _, body = http("GET", url, timeout=60)
    if st != 200:
        return []
    return json.loads(body)["data"]["result"]


def pq(expr, t):
    return prom("query", query=expr, time=f"{t:.3f}")


def pq1(expr, t):
    res = pq(expr, t)
    try:
        return float(res[0]["value"][1])
    except (IndexError, KeyError, ValueError):
        return None


def save_json(name, obj):
    os.makedirs(OUT, exist_ok=True)
    with open(os.path.join(OUT, name), "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1, default=str)
    print(f"[lab4] saved -> results/lab4/{name}", flush=True)


def save_text(name, text):
    os.makedirs(OUT, exist_ok=True)
    with open(os.path.join(OUT, name), "w", encoding="utf-8") as f:
        f.write(text.rstrip() + "\n")
    print(text)
    print(f"[lab4] saved -> results/lab4/{name}", flush=True)


def load_json(name):
    path = os.path.join(OUT, name)
    if not os.path.exists(path):
        sys.exit(f"Немає results/lab4/{name}, спершу виконайте відповідний крок")
    return json.load(open(path, encoding="utf-8"))


def wait_until(pred, timeout, what, step=1.0):
    t_end = time.time() + timeout
    while time.time() < t_end:
        try:
            if pred():
                return True
        except Exception:
            pass
        time.sleep(step)
    sys.exit(f"не дочекались: {what}")


def worker_pods():
    r = kubectl("get", "pods", "-l", "app=worker", "-o", "json")
    pods = []
    for p in json.loads(r.stdout)["items"]:
        cs = (p["status"].get("containerStatuses") or [{}])[0]
        pods.append({"name": p["metadata"]["name"], "node": p["spec"].get("nodeName"),
                     "phase": p["status"].get("phase"), "ready": bool(cs.get("ready")),
                     "restarts": cs.get("restartCount", 0),
                     "terminating": p["metadata"].get("deletionTimestamp") is not None})
    return pods


def worker_targets_up():
    st, _, body = http("GET", f"{PROM}/api/v1/targets?state=active")
    if st != 200:
        return 0
    return sum(1 for t in json.loads(body)["data"]["activeTargets"]
               if t["labels"].get("job") == "worker" and t["health"] == "up")


def current_worker_env():
    r = kubectl("get", "deployment", "worker", "-o", "json")
    c = json.loads(r.stdout)["spec"]["template"]["spec"]["containers"][0]
    return {e["name"]: e.get("value") for e in c.get("env", []) if "value" in e}


def set_worker_env(**overrides):
    want = dict(DEFAULT_ENV)
    want.update({k: str(v) for k, v in overrides.items()})
    cur = current_worker_env()
    diff = {k: v for k, v in want.items() if cur.get(k) != v}
    if diff:
        kubectl("set", "env", "deployment/worker", *[f"{k}={v}" for k, v in diff.items()], quiet=False)
        kubectl("rollout", "status", "deployment/worker", "--timeout=300s")
    settle_workers()
    return want


def settle_workers(n=None):
    def ok():
        pods = worker_pods()
        live = [p for p in pods if not p["terminating"]]
        target = n if n is not None else len(live)
        return len(pods) == target and all(p["ready"] for p in live)
    wait_until(ok, 300, "готові поди worker")


def scale_workers(n):
    kubectl("scale", "deployment/worker", f"--replicas={n}", quiet=False)
    settle_workers(n)
    if n > 0:
        wait_until(lambda: worker_targets_up() == n, 120, f"{n} цілей worker у Prometheus")
    time.sleep(3)


def reset_tasks():
    psql("TRUNCATE task_results, task_events, tasks RESTART IDENTITY CASCADE")


def schema_naive():
    psql("ALTER TABLE task_results DROP CONSTRAINT IF EXISTS task_results_pkey; "
         "CREATE INDEX IF NOT EXISTS idx_task_results_task ON task_results (task_id)")


def schema_normal():
    psql("TRUNCATE task_results; DROP INDEX IF EXISTS idx_task_results_task; "
         "ALTER TABLE task_results DROP CONSTRAINT IF EXISTS task_results_pkey; "
         "ALTER TABLE task_results ADD PRIMARY KEY (task_id)")


def wait_drained(timeout=900):
    t_end = time.time() + timeout
    last = None
    while time.time() < t_end:
        try:
            s = stats()["tasks"]
        except Exception:
            time.sleep(1)
            continue
        if s["queued"] == 0 and s["running"] == 0:
            return True
        if s != last:
            print(f"[lab4] queued={s['queued']} running={s['running']} done={s['done']} failed={s['failed']}",
                  flush=True)
            last = s
        time.sleep(2)
    print("[lab4] !!! черга не спорожніла за відведений час", flush=True)
    return False


class Sampler(threading.Thread):
    def __init__(self):
        super().__init__(daemon=True)
        self.rows, self.stop_evt = [], threading.Event()

    def run(self):
        while not self.stop_evt.is_set():
            t0 = time.time()
            try:
                d = stats()
                self.rows.append({"host": d["host_time"], "db": d["db_time"], **d["tasks"],
                                  "lock_waits": d["lock_waits"], "locks_not_granted": d["locks_not_granted"],
                                  "active": d["active"], "connections": d["connections"]})
            except Exception:
                pass
            self.stop_evt.wait(max(0.0, 1.0 - (time.time() - t0)))

    def stop(self):
        self.stop_evt.set()
        self.join(timeout=5)
        return self.rows


def loadgen_cmd(rate, duration, name, procs=1):
    return [sys.executable, LOADGEN, "--url", WEB, "--method", "POST", "--path", "/consultations/{id}/tasks",
            "--profile", "const", "--rate", str(rate), "--duration", str(duration), "--warmup", "0",
            "--procs", str(procs), "--conns", "8", "--capture", "--out", os.path.join(OUT, name)]


def create_tasks(rate, duration, name):
    cmd = loadgen_cmd(rate, duration, name)
    print(">>>", " ".join(cmd), flush=True)
    subprocess.run(cmd, cwd=ROOT, check=True)
    return json.load(open(os.path.join(OUT, name), encoding="utf-8"))


def start_tasks(rate, duration, name):
    cmd = loadgen_cmd(rate, duration, name)
    print(">>>", " ".join(cmd), flush=True)
    return subprocess.Popen(cmd, cwd=ROOT)


def pod_logs(name, previous=False):
    args = ["logs", name] + (["--previous"] if previous else [])
    r = kubectl(*args, check=False)
    out = []
    for line in r.stdout.splitlines():
        try:
            out.append(json.loads(line))
        except ValueError:
            pass
    return out


def done_per_task(logs):
    c = {}
    for ev in logs:
        if ev.get("ev") == "done":
            c.setdefault(ev["task"], []).append(ev["worker"])
    return c


def db_now():
    return float(sql1("SELECT extract(epoch FROM clock_timestamp())"))


def worker_prom_summary(t0, t1):
    w = max(10, int(math.ceil(t1 - t0)) + 5)
    out = {"window_s": w}
    out["claim_p99_s"] = pq1(f'histogram_quantile(0.99, sum by (le) (increase(worker_task_duration_seconds_bucket{{step="claim"}}[{w}s])))', t1)
    out["claim_p50_s"] = pq1(f'histogram_quantile(0.50, sum by (le) (increase(worker_task_duration_seconds_bucket{{step="claim"}}[{w}s])))', t1)
    for r in pq(f"sum by (result) (increase(worker_claims_total[{w}s]))", t1):
        out[f"claims_{r['metric'].get('result')}"] = float(r["value"][1])
    for r in pq(f"sum by (result) (increase(worker_tasks_total[{w}s]))", t1):
        out[f"tasks_{r['metric'].get('result')}"] = float(r["value"][1])
    sums = {r["metric"].get("step"): float(r["value"][1]) for r in
            pq(f"sum by (step) (increase(worker_task_duration_seconds_sum[{w}s]))", t1)}
    cnts = {r["metric"].get("step"): float(r["value"][1]) for r in
            pq(f"sum by (step) (increase(worker_task_duration_seconds_count[{w}s]))", t1)}
    out["step_mean_s"] = {k: sums[k] / cnts[k] for k in sums if cnts.get(k)}
    out["db_tps"] = pq1(f'sum(rate(pg_stat_database_xact_commit{{datname="{DB_NAME}"}}[{w}s])) + '
                        f'sum(rate(pg_stat_database_xact_rollback{{datname="{DB_NAME}"}}[{w}s]))', t1)
    out["db_cpu_cores"] = pq1(f'sum(rate(container_cpu_usage_seconds_total{{namespace="{NS}",pod="db-0",container="postgres"}}[{w}s]))', t1)
    out["worker_cpu_cores"] = {r["metric"].get("pod"): float(r["value"][1]) for r in pq(
        f'sum by (pod) (rate(container_cpu_usage_seconds_total{{namespace="{NS}",container="worker"}}[{w}s]))', t1)}
    return out


def db_window_stats(t0, t1):
    w = max(15, int(round(t1 - t0)))
    return {"db_tps": pq1(f'sum(rate(pg_stat_database_xact_commit{{datname="{DB_NAME}"}}[{w}s])) + '
                          f'sum(rate(pg_stat_database_xact_rollback{{datname="{DB_NAME}"}}[{w}s]))', t1),
            "db_cpu_cores": pq1(f'sum(rate(container_cpu_usage_seconds_total{{namespace="{NS}",pod="db-0",container="postgres"}}[{w}s]))', t1)}


def completions_per_second():
    rows = sqlj("SELECT floor(extract(epoch FROM finished_at))::bigint AS s, count(*) AS n FROM tasks "
                "WHERE status = 'done' GROUP BY 1 ORDER BY 1")
    return {int(r["s"]): int(r["n"]) for r in rows}


def task_counts():
    return {r["status"]: r["n"] for r in sqlj("SELECT status, count(*) AS n FROM tasks GROUP BY status")}


def results_dups():
    return sqlj("SELECT task_id, count(*) AS n, array_agg(worker_id ORDER BY created_at) AS workers "
                "FROM task_results GROUP BY task_id HAVING count(*) > 1 ORDER BY task_id")


def cmd_info(_):
    info = json.loads(sh(["docker", "info", "--format", "{{json .}}"]).stdout)
    data = {"docker_ncpu": info.get("NCPU"), "docker_mem_gib": round(info.get("MemTotal", 0) / 2 ** 30, 2),
            "docker_server_version": info.get("ServerVersion")}
    save_json("cluster_info.json", data)
    text = [sh(["kubectl", "get", "nodes", "-o", "wide"]).stdout,
            kubectl("get", "pods", "-o", "wide").stdout,
            kubectl("get", "deploy,statefulset,svc,configmap").stdout]
    save_text("cluster_info.txt", "\n".join(text))


def cmd_check(_):
    set_worker_env()
    scale_workers(1)
    reset_tasks()
    lines = []
    p = lines.append
    p("> kubectl -n lab4 get pods -o wide")
    p(kubectl("get", "pods", "-o", "wide").stdout.rstrip())
    p("")
    p("> \\d tasks")
    p(psql("\\d tasks"))
    p("")
    p("> \\d task_results")
    p(psql("\\d task_results"))
    p("")
    st, _, body = http("POST", f"{WEB}/consultations/1/tasks")
    task = json.loads(body)
    p(f"POST /consultations/1/tasks -> {st}")
    p(json.dumps(task, ensure_ascii=False))
    st, _, body = http("POST", f"{WEB}/consultations/999999/tasks")
    p(f"POST /consultations/999999/tasks -> {st} {body.decode()}")
    time.sleep(3)
    st, _, body = http("GET", f"{WEB}/tasks/{task['id']}")
    p(f"GET /tasks/{task['id']} -> {st}")
    p(json.dumps(json.loads(body), ensure_ascii=False, indent=1))
    st, _, body = http("GET", f"{WEB}/tasks/999999")
    p(f"GET /tasks/999999 -> {st}")
    st, _, body = http("GET", f"{WEB}/tasks?status=done&limit=5&offset=0")
    d = json.loads(body)
    p(f"GET /tasks?status=done&limit=5&offset=0 -> {st}, total={d['total']}, items={len(d['items'])}")
    st, _, body = http("GET", f"{WEB}/tasks?status=bogus")
    p(f"GET /tasks?status=bogus -> {st}")
    p("")
    from slice_proc import process_slice
    local = process_slice(task["seed"])
    remote = json.loads(http("GET", f"{WEB}/tasks/{task['id']}")[2])["result"]["result"]
    p(f"Результат обробки зрізу seed={task['seed']} локально: {json.dumps(local)}")
    p(f"Збігається з результатом воркера: {'так' if local == remote else 'ні'}")
    p("")
    time.sleep(8)
    p("> ряди в Prometheus")
    t = time.time()
    for expr in ("tasks_queued", "tasks_running", "sum by (result) (worker_tasks_total)",
                 "sum by (result) (worker_claims_total)",
                 'sum by (step) (worker_task_duration_seconds_count)', "worker_tasks_in_flight"):
        res = pq(expr, t)
        p(f"{expr}: " + ", ".join(f"{ {k: v for k, v in r['metric'].items() if k in ('result', 'step', 'pod')} } = {r['value'][1]}"
                                 for r in res[:6]) if res else f"{expr}: немає даних")
    p(f"цілі worker у Prometheus у стані UP: {worker_targets_up()}")
    save_text("check.txt", "\n".join(lines))


def cmd_t20(_):
    set_worker_env()
    scale_workers(1)
    reset_tasks()
    pod = [p for p in worker_pods() if not p["terminating"]][0]["name"]
    t0 = time.time()
    d0 = db_now()
    create_tasks(20, 1, "t20_create.json")
    wait_drained(300)
    time.sleep(8)
    d1 = db_now()
    logs = [e for e in pod_logs(pod) if e.get("ev") == "done" and e["ts"] >= t0 - 1]
    fetch = [e["fetch"] for e in logs]
    proc = [e["process"] for e in logs]
    store = [e["store"] for e in logs]
    res = {"pod": pod, "tasks": len(logs), "counts": task_counts(),
           "fetch_mean_s": statistics.fmean(fetch), "process_mean_s": statistics.fmean(proc),
           "store_mean_s": statistics.fmean(store),
           "process_std_s": statistics.stdev(proc) if len(proc) > 1 else 0.0,
           "t_io_s": statistics.fmean(fetch) + statistics.fmean(store), "t_cpu_s": statistics.fmean(proc),
           "per_task": logs, "prom": worker_prom_summary(d0, d1)}
    res["x1_estimate"] = 1.0 / (res["t_io_s"] + res["t_cpu_s"] + POLL_MS / 2000.0)
    save_json("t20.json", res)
    print(f"[lab4] t_io = {res['t_io_s'] * 1000:.1f} мс, t_cpu = {res['t_cpu_s'] * 1000:.1f} мс")


def series_run(name, extra_env, naive=False):
    scale_workers(0)
    if naive:
        schema_naive()
    else:
        schema_normal()
    reset_tasks()
    env = set_worker_env(**extra_env)
    scale_workers(R)
    pods = [p["name"] for p in worker_pods() if not p["terminating"]]
    sampler = Sampler()
    sampler.start()
    t0 = time.time()
    d0 = db_now()
    create_tasks(100, 3, f"{name}_create.json")
    wait_drained(600)
    t1 = time.time()
    rows = sampler.stop()
    time.sleep(8)
    d1 = db_now()
    logs = []
    for p in pods:
        logs += pod_logs(p)
    logs = [e for e in logs if e.get("ts", 0) >= t0 - 1]
    per_task = done_per_task(logs)
    claims = {}
    for e in logs:
        if e.get("ev") == "claim":
            claims.setdefault(e["task"], []).append(e["worker"])
    dups = results_dups()
    n = int(sql1("SELECT count(*) FROM tasks"))
    res = {"name": name, "env": env, "tasks": n, "counts": task_counts(),
           "results_rows": int(sql1("SELECT count(*) FROM task_results")),
           "dup_results": len(dups), "D_results": len(dups) / n if n else None,
           "dup_logs": sum(1 for v in per_task.values() if len(v) > 1),
           "D_logs": sum(1 for v in per_task.values() if len(v) > 1) / n if n else None,
           "multi_claim_logs": sum(1 for v in claims.values() if len(v) > 1),
           "dup_examples": dups[:10], "duration_s": t1 - t0,
           "lock_waits_max": max((r["lock_waits"] for r in rows), default=0),
           "locks_not_granted_max": max((r["locks_not_granted"] for r in rows), default=0),
           "samples": rows, "pods": pods, "prom": worker_prom_summary(d0, d1)}
    save_json(f"{name}.json", res)
    print(f"[lab4] {name}: D за результатами = {res['D_results']:.3f}, D за журналами = {res['D_logs']:.3f}, "
          f"lock waits max = {res['lock_waits_max']}, p99 claim = {res['prom'].get('claim_p99_s')}")
    return res


def cmd_naive(a):
    series_run(f"naive_poll{a.poll}", {"CLAIM_MODE": "naive", "RESULT_MODE": "insert", "LEASE_SECONDS": 0,
                                       "HEARTBEAT": 0, "POLL_MS": a.poll}, naive=True)


def cmd_lock(a):
    series_run(f"lock_{a.mode}", {"CLAIM_MODE": a.mode, "RESULT_MODE": "upsert", "LEASE_SECONDS": 0,
                                  "HEARTBEAT": 0, "POLL_MS": 1})


def cmd_default(_):
    scale_workers(0)
    schema_normal()
    reset_tasks()
    set_worker_env()
    scale_workers(R)
    print("[lab4] воркери повернуті до налаштувань за варіантом:", DEFAULT_ENV)


def python_pid(pod):
    r = kubectl("exec", pod, "--", "pgrep", "-o", "-x", "python")
    return r.stdout.split()[0]


def cmd_lease(_):
    scale_workers(0)
    schema_normal()
    reset_tasks()
    set_worker_env()
    scale_workers(2)
    pods = [p["name"] for p in worker_pods() if not p["terminating"]]
    victim = pods[0]
    pid = python_pid(victim)
    t0 = time.time()
    proc = start_tasks(25, 4, "lease_create.json")
    time.sleep(1.5)
    before = []
    for _ in range(40):
        kubectl("exec", victim, "--", "kill", "-STOP", pid, quiet=False)
        t_stop = time.time()
        db_stop = db_now()
        before = sqlj(f"SELECT id, status, attempts, token, worker_id, lease_until, started_at FROM tasks "
                      f"WHERE status = 'running' AND worker_id = '{victim}'")
        if before:
            break
        kubectl("exec", victim, "--", "kill", "-CONT", pid)
        time.sleep(0.2)
    if not before:
        sys.exit("не вдалося зупинити воркер під час обробки задачі")
    print(f"[lab4] {victim} зупинено (kill -STOP {pid}), задача в обробці: {before}", flush=True)
    time.sleep(2 * LEASE)
    kubectl("exec", victim, "--", "kill", "-CONT", pid, quiet=False)
    t_cont = time.time()
    proc.wait()
    wait_drained(300)
    time.sleep(3)
    ids = [b["id"] for b in before]
    idlist = ",".join(str(i) for i in ids) or "0"
    after = sqlj(f"SELECT id, status, attempts, token, worker_id, started_at, finished_at FROM tasks WHERE id IN ({idlist})")
    results = sqlj(f"SELECT task_id, token, worker_id, created_at FROM task_results WHERE task_id IN ({idlist})")
    events = sqlj(f"SELECT task_id, event, worker_id, token, at FROM task_events WHERE task_id IN ({idlist}) ORDER BY at")
    vlogs = [e for e in pod_logs(victim) if e.get("ev") in ("lost", "claim", "done") and e.get("task") in ids]
    res = {"pods": pods, "victim": victim, "pid": pid, "t_stop": t_stop, "t_cont": t_cont, "db_stop": db_stop,
           "stopped_seconds": t_cont - t_stop, "before": before, "after": after, "results": results,
           "events": events, "victim_logs": vlogs,
           "lost_lines": [e for e in pod_logs(victim) if e.get("ev") == "lost"],
           "counts": task_counts(), "dup_results": len(results_dups()),
           "pid1_note": kubectl("exec", victim, "--", "ps", "-o", "pid,comm,args", check=False).stdout}
    save_json("lease.json", res)
    for line in res["lost_lines"]:
        print(json.dumps(line, ensure_ascii=False))


def cmd_scale(a):
    w, b = a.w, a.batch
    scale_workers(0)
    schema_normal()
    reset_tasks()
    env = set_worker_env(BATCH=b)
    scale_workers(w)
    time.sleep(5)
    sampler = Sampler()
    sampler.start()
    t0 = time.time()
    db0 = db_now()
    created = create_tasks(200, 2, f"scale_W{w}_b{b}_create.json")
    queued0 = len(created.get("created", []))
    wait_drained(1800)
    t1 = time.time()
    rows = sampler.stop()
    time.sleep(8)
    db1 = db_now()
    cps = completions_per_second()
    t_empty = float(sql1("SELECT extract(epoch FROM max(started_at)) FROM tasks"))
    first = sqlj("SELECT worker_id, extract(epoch FROM min(started_at)) AS t FROM tasks GROUP BY worker_id")
    all_active = max(float(r["t"]) for r in first) if first else db0
    ws = max(t_empty - 30, math.ceil(all_active))
    secs = list(range(int(math.ceil(ws)), int(math.floor(t_empty))))
    if len(secs) < 5:
        secs = list(range(int(math.ceil(all_active)), int(math.floor(t_empty)) + 1))
    secs = full_seconds(secs, cps)
    per = [cps.get(s, 0) for s in secs]
    t_first = float(sql1("SELECT extract(epoch FROM min(started_at)) FROM tasks"))
    t_last = float(sql1("SELECT extract(epoch FROM max(finished_at)) FROM tasks"))
    done = int(sql1("SELECT count(*) FROM tasks WHERE status = 'done'"))
    res = {"W": w, "batch": b, "env": env, "queued_before": queued0, "counts": task_counts(),
           "X": statistics.fmean(per) if per else None, "X_std": statistics.stdev(per) if len(per) > 1 else 0.0,
           "window_seconds": len(per), "window": [secs[0], secs[-1] + 1] if secs else None,
           "per_second_window": per, "X_overall": done / (t_last - t_first) if t_last > t_first else None,
           "t_empty": t_empty, "all_active": all_active, "t_first": t_first, "t_last": t_last,
           "drain_seconds": t_empty - t_first, "db_t0": db0, "db_t1": db1,
           "completions": {str(k): v for k, v in cps.items()},
           "worker_first_claim": first, "samples": rows,
           "prom": worker_prom_summary(db0, db1),
           "prom_window": db_window_stats(secs[0], secs[-1] + 1) if secs else {}}
    save_json(f"scale_W{w}_b{b}.json", res)
    print(f"[lab4] W={w} b={b}: X = {res['X']:.2f} ± {res['X_std']:.2f} задач/с за {len(per)} с, "
          f"p99 захоплення = {res['prom'].get('claim_p99_s')}")


def full_seconds(secs, cps):
    secs = list(secs)
    if len(secs) < 3:
        return secs
    med = statistics.median(cps.get(s, 0) for s in secs)
    while len(secs) > 1 and cps.get(secs[-1], 0) < 0.5 * med:
        secs.pop()
    while len(secs) > 1 and cps.get(secs[0], 0) < 0.5 * med:
        secs.pop(0)
    return secs


def x_r():
    return load_json(f"scale_W{R}_b1.json")["X"]


def cmd_little(a):
    scale_workers(0)
    schema_normal()
    reset_tasks()
    set_worker_env()
    scale_workers(R)
    xr = x_r()
    rate = round(a.factor * xr, 2)
    sampler = Sampler()
    sampler.start()
    t0 = time.time()
    create_tasks(rate, a.duration, f"little_{a.factor}_create.json")
    t_end = time.time()
    at_end = stats()
    wait_drained(3600)
    rows = sampler.stop()
    time.sleep(8)
    t_last = float(sql1("SELECT extract(epoch FROM max(created_at)) FROM tasks"))
    t_first = float(sql1("SELECT extract(epoch FROM min(created_at)) FROM tasks"))
    win = 120.0
    ws = t_last - win
    lam = int(sql1(f"SELECT count(*) FROM tasks WHERE created_at > to_timestamp({ws})")) / win
    wq = float(sql1(f"SELECT avg(extract(epoch FROM started_at - created_at)) FROM tasks "
                    f"WHERE created_at > to_timestamp({ws}) AND started_at IS NOT NULL"))
    lq_prom = pq1(f"avg_over_time(tasks_queued[{int(win)}s])", t_last)
    lq_samples = [r["queued"] for r in rows if ws <= r["db"] <= t_last]
    lq_sampled = statistics.fmean(lq_samples) if lq_samples else None
    wq_first = float(sql1("SELECT avg(w) FROM (SELECT extract(epoch FROM started_at - created_at) AS w "
                          "FROM tasks ORDER BY id LIMIT 100) t"))
    wq_last = float(sql1("SELECT avg(w) FROM (SELECT extract(epoch FROM started_at - created_at) AS w "
                         "FROM tasks ORDER BY id DESC LIMIT 100) t"))
    res = {"factor": a.factor, "X_R": xr, "rate": rate, "duration": a.duration, "t_first": t_first,
           "t_last": t_last, "created": int(sql1("SELECT count(*) FROM tasks")),
           "lambda": lam, "W_q": wq, "lambda_x_Wq": lam * wq, "L_q_prom": lq_prom, "L_q_sampled": lq_sampled,
           "diff_pct_prom": abs(lam * wq - lq_prom) / lq_prom * 100 if lq_prom else None,
           "diff_pct_sampled": abs(lam * wq - lq_sampled) / lq_sampled * 100 if lq_sampled else None,
           "queue_at_end": at_end["tasks"]["queued"], "W_q_first100": wq_first, "W_q_last100": wq_last,
           "counts": task_counts(), "samples": rows, "host_t0": t0, "host_t_end": t_end,
           "prom": worker_prom_summary(t_first, t_last)}
    save_json(f"little_{a.factor}.json", res)
    print(f"[lab4] λ = {lam:.2f}, W_q = {wq * 1000:.1f} мс, λ·W_q = {lam * wq:.3f}, "
          f"L_q (Prometheus) = {lq_prom}, L_q (кожну секунду) = {lq_sampled}, черга в кінці = {res['queue_at_end']}")


class PodWatcher(threading.Thread):
    def __init__(self):
        super().__init__(daemon=True)
        self.exits = {}
        self.proc = None

    def run(self):
        self.proc = subprocess.Popen(["kubectl", "-n", NS, "get", "pods", "-l", "app=worker", "-w", "-o", "json"],
                                     stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True,
                                     encoding="utf-8", errors="replace")
        dec = json.JSONDecoder()
        buf = ""
        for chunk in iter(lambda: self.proc.stdout.read(1), ""):
            buf += chunk
            if chunk != "}":
                continue
            try:
                obj, end = dec.raw_decode(buf.lstrip())
            except ValueError:
                continue
            buf = ""
            name = obj.get("metadata", {}).get("name")
            for cs in obj.get("status", {}).get("containerStatuses", []) or []:
                for key in ("state", "lastState"):
                    term = (cs.get(key) or {}).get("terminated")
                    if term:
                        self.exits[name] = {"exitCode": term.get("exitCode"), "reason": term.get("reason"),
                                            "finishedAt": term.get("finishedAt")}

    def stop(self):
        if self.proc:
            self.proc.terminate()


class LogFollower:
    def __init__(self, pods):
        self.files, self.procs = {}, []
        for p in pods:
            path = os.path.join(OUT, f"_log_{p}.txt")
            f = open(path, "w", encoding="utf-8")
            self.files[p] = path
            self.procs.append((subprocess.Popen(["kubectl", "-n", NS, "logs", "-f", p], stdout=f,
                                                stderr=subprocess.DEVNULL), f))

    def stop(self):
        out = {}
        for proc, f in self.procs:
            proc.terminate()
            f.close()
        for p, path in self.files.items():
            evs = []
            for line in open(path, encoding="utf-8", errors="replace"):
                try:
                    evs.append(json.loads(line))
                except ValueError:
                    pass
            out[p] = evs
            os.remove(path)
        return out


def cmd_sigterm(a):
    b = a.batch
    scale_workers(0)
    schema_normal()
    reset_tasks()
    set_worker_env(BATCH=b)
    scale_workers(R)
    xr = x_r()
    rate = round(a.factor * xr, 2)
    old = [p["name"] for p in worker_pods() if not p["terminating"]]
    watcher = PodWatcher()
    watcher.start()
    follower = LogFollower(old)
    t0 = time.time()
    proc = start_tasks(rate, a.duration, f"sigterm_b{b}_create.json")
    time.sleep(a.at)
    db_restart = db_now()
    held_before = sqlj("SELECT id, worker_id, token FROM tasks WHERE status = 'running'")
    kubectl("rollout", "restart", "deployment/worker", quiet=False)
    kubectl("rollout", "status", "deployment/worker", "--timeout=300s", quiet=False)
    proc.wait()
    wait_drained(1800)
    time.sleep(5)
    watcher.stop()
    old_logs = follower.stop()
    new = [p["name"] for p in worker_pods() if not p["terminating"]]
    new_logs = []
    for p in new:
        new_logs += pod_logs(p)
    all_logs = [e for evs in old_logs.values() for e in evs] + new_logs
    returned = sqlj("SELECT task_id, worker_id, token, at FROM task_events WHERE event = 'returned' ORDER BY at")
    per_task = done_per_task(all_logs)
    res = {"batch": b, "rate": rate, "X_R": xr, "duration": a.duration, "restart_at_s": a.at,
           "db_restart": db_restart, "old_pods": old, "new_pods": new, "held_before_restart": held_before,
           "exit_codes": {p: watcher.exits.get(p) for p in old},
           "exit_lines": {p: [e for e in evs if e.get("ev") in ("sigterm", "returned", "exit")] for p, evs in old_logs.items()},
           "returned": returned, "returned_count": len(returned),
           "returned_by_logs": sum(1 for evs in old_logs.values() for e in evs if e.get("ev") == "returned"),
           "counts": task_counts(), "failed": task_counts().get("failed", 0),
           "multi_results": len(results_dups()),
           "multi_done_logs": sum(1 for v in per_task.values() if len(v) > 1),
           "attempts_gt1": int(sql1("SELECT count(*) FROM tasks WHERE attempts > 1")),
           "attempts_dist": sqlj("SELECT attempts, count(*) AS n FROM tasks GROUP BY 1 ORDER BY 1")}
    res["factor"] = a.factor
    save_json(f"sigterm_b{b}" + ("" if a.factor == 0.7 else f"_x{a.factor}") + ".json", res)
    print(f"[lab4] b={b}: коди завершення {res['exit_codes']}, повернуто в чергу {res['returned_count']}, "
          f"failed {res['failed']}, задач з >1 результатом {res['multi_results']}, attempts>1 {res['attempts_gt1']}")


def cmd_fail(a):
    scale_workers(0)
    schema_normal()
    reset_tasks()
    set_worker_env(FAIL_RATE=a.fail_rate)
    scale_workers(R)
    xr = x_r()
    rate = round(0.7 * xr, 2)
    sampler = Sampler()
    sampler.start()
    t0 = time.time()
    db0 = db_now()
    proc = start_tasks(rate, a.duration, "fail_create.json")
    time.sleep(a.at)
    victim, tasks = None, []
    t_end = time.time() + 60
    while time.time() < t_end and victim is None:
        live = {p["name"]: p for p in worker_pods() if not p["terminating"] and p["ready"]}
        running = sqlj("SELECT id, worker_id, attempts, token, started_at FROM tasks WHERE status = 'running'")
        for r in running:
            if r["worker_id"] in live:
                victim = r["worker_id"]
                break
        if victim is None:
            time.sleep(0.3)
    if victim is None:
        sys.exit("не знайшлося воркера з задачею в обробці")
    pods_before = worker_pods()
    tasks = sqlj(f"SELECT id, worker_id, attempts, token, started_at, lease_until FROM tasks "
                 f"WHERE status = 'running' AND worker_id = '{victim}'")
    db_del = db_now()
    kubectl("delete", "pod", victim, "--grace-period=0", "--force", check=False, quiet=False)
    t_del = time.time()
    ids = [t["id"] for t in tasks]
    idlist = ",".join(str(i) for i in ids) or "0"
    requeue = {}
    t_wait = time.time() + 60
    while time.time() < t_wait and len(requeue) < len(ids):
        for ev in sqlj(f"SELECT task_id, event, extract(epoch FROM at) AS at FROM task_events "
                       f"WHERE task_id IN ({idlist}) AND event IN ('requeued', 'failed') ORDER BY at"):
            requeue.setdefault(ev["task_id"], {"event": ev["event"], "at": float(ev["at"]),
                                               "after_delete_s": float(ev["at"]) - db_del})
        time.sleep(0.5)
    proc.wait()
    db_end_create = float(sql1("SELECT extract(epoch FROM max(created_at)) FROM tasks"))
    drained = wait_drained(a.drain_timeout)
    db_run_end = db_now()
    pods_after = worker_pods()
    pods_text = kubectl("get", "pods", "-l", "app=worker").stdout
    at_run_end = {"counts": task_counts(), "attempts_dist": sqlj(
        "SELECT attempts, status, count(*) AS n FROM tasks GROUP BY 1, 2 ORDER BY 1, 2")}
    if not drained:
        print("[lab4] черга не спорожніла з FAIL_RATE, вимикаю падіння і дообробляю чергу", flush=True)
    set_worker_env()
    drained_after = wait_drained(3600)
    rows = sampler.stop()
    time.sleep(8)
    db1 = db_now()
    scen = sqlj(f"SELECT t.id, t.status, t.attempts, t.token, r.worker_id AS completed_by, "
                f"(SELECT count(*) FROM task_results x WHERE x.task_id = t.id) AS results, "
                f"extract(epoch FROM t.finished_at) AS finished_at "
                f"FROM tasks t LEFT JOIN task_results r ON r.task_id = t.id WHERE t.id IN ({idlist}) ORDER BY t.id")
    total = int(sql1("SELECT count(*) FROM tasks"))
    dist = sqlj("SELECT attempts, status, count(*) AS n FROM tasks GROUP BY 1, 2 ORDER BY 1, 2")
    gt1 = int(sql1("SELECT count(*) FROM tasks WHERE attempts > 1"))
    failed = int(sql1("SELECT count(*) FROM tasks WHERE status = 'failed'"))
    cps = completions_per_second()
    steady = [cps.get(s, 0) for s in range(int(db0) + 30, int(db_end_create))]
    restarts_victim = next((p["restarts"] for p in pods_before if p["name"] == victim), None)
    series = {}
    for key in ("tasks_queued", "tasks_running"):
        res_ = prom("query_range", query=key, start=f"{db0 - 5:.3f}", end=f"{db1:.3f}", step=5)
        series[key] = res_[0]["values"] if res_ else []
    res = {"fail_rate": a.fail_rate, "rate": rate, "X_R": xr, "duration": a.duration, "scenario_at_s": a.at,
           "db_t0": db0, "db_delete": db_del, "db_t1": db1, "db_end_create": db_end_create, "drained": drained,
           "db_run_end": db_run_end, "at_run_end": at_run_end, "drained_after_reset": drained_after,
           "victim": victim, "victim_tasks_before": tasks, "requeue": {str(k): v for k, v in requeue.items()},
           "scenario_tasks_after": scen, "pods_before": pods_before, "pods_after": pods_after,
           "pods_text": pods_text, "victim_restarts_before_delete": restarts_victim,
           "restarts_total": sum(p["restarts"] for p in pods_after) + (restarts_victim or 0),
           "total_tasks": total, "attempts_dist": dist, "attempts_gt1": gt1,
           "share_attempts_gt1": gt1 / total if total else None, "failed": failed,
           "share_failed": failed / total if total else None,
           "multi_results": len(results_dups()), "counts": task_counts(),
           "X_run": statistics.fmean(steady) if steady else None,
           "X_run_std": statistics.stdev(steady) if len(steady) > 1 else None,
           "completions": {str(k): v for k, v in cps.items()}, "series": series, "samples": rows,
           "prom": worker_prom_summary(db0, db1)}
    save_json("fail.json", res)
    print(f"[lab4] Ф1: видалено {victim}, задачі {ids}, повернення в чергу {requeue}")
    print(pods_text)


def cmd_all(a):
    for f, kw in ((cmd_check, {}), (cmd_t20, {}), (cmd_naive, {"poll": 10}), (cmd_naive, {"poll": 1}),
                  (cmd_lock, {"mode": "skip"}), (cmd_lock, {"mode": "forupdate"}), (cmd_default, {}),
                  (cmd_lease, {}), (cmd_scale, {"w": 1, "batch": 1}), (cmd_scale, {"w": 2, "batch": 1}),
                  (cmd_scale, {"w": R, "batch": 1}), (cmd_scale, {"w": R, "batch": 10}),
                  (cmd_little, {"factor": 0.7, "duration": 180}), (cmd_little, {"factor": 1.3, "duration": 120}),
                  (cmd_sigterm, {"batch": 1, "duration": 90, "at": 30, "factor": 0.7}),
                  (cmd_sigterm, {"batch": 10, "duration": 90, "at": 30, "factor": 0.7}),
                  (cmd_sigterm, {"batch": 1, "duration": 60, "at": 30, "factor": 1.3}),
                  (cmd_sigterm, {"batch": 10, "duration": 60, "at": 30, "factor": 1.3}),
                  (cmd_fail, {"fail_rate": 0.15, "duration": 300, "at": 150, "drain_timeout": 300})):
        f(argparse.Namespace(**kw))


def main():
    ap = argparse.ArgumentParser(description="Прогони ЛР4")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("info")
    sub.add_parser("check")
    sub.add_parser("t20")
    s = sub.add_parser("naive")
    s.add_argument("--poll", type=int, default=POLL_MS)
    s = sub.add_parser("lock")
    s.add_argument("--mode", choices=["skip", "forupdate"], required=True)
    sub.add_parser("default")
    sub.add_parser("lease")
    s = sub.add_parser("scale")
    s.add_argument("--w", type=int, required=True)
    s.add_argument("--batch", type=int, default=1)
    s = sub.add_parser("little")
    s.add_argument("--factor", type=float, required=True)
    s.add_argument("--duration", type=int, required=True)
    s = sub.add_parser("sigterm")
    s.add_argument("--batch", type=int, default=1)
    s.add_argument("--duration", type=int, default=90)
    s.add_argument("--at", type=int, default=30)
    s.add_argument("--factor", type=float, default=0.7)
    s = sub.add_parser("fail")
    s.add_argument("--fail-rate", type=float, default=0.15)
    s.add_argument("--duration", type=int, default=300)
    s.add_argument("--at", type=int, default=150)
    s.add_argument("--drain-timeout", type=int, default=300)
    sub.add_parser("all")
    a = ap.parse_args()
    os.makedirs(OUT, exist_ok=True)
    {"info": cmd_info, "check": cmd_check, "t20": cmd_t20, "naive": cmd_naive, "lock": cmd_lock,
     "default": cmd_default, "lease": cmd_lease, "scale": cmd_scale, "little": cmd_little,
     "sigterm": cmd_sigterm, "fail": cmd_fail, "all": cmd_all}[a.cmd](a)


if __name__ == "__main__":
    main()
