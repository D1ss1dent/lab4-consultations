import argparse
import json
import os
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.request

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
CLUSTER = "lab4"
NS = "lab4"
IMAGE = "lab4-web:1.0"
WORKER_IMAGE = "lab4-worker:1.0"
INFRA_NODE = f"k3d-{CLUSTER}-server-0"
WEB_URL = "http://127.0.0.1:8080"


def run(args, check=True, capture=False, input_text=None, quiet=False):
    if not quiet:
        print(">>>", " ".join(args), flush=True)
    r = subprocess.run(args, cwd=ROOT, text=True, encoding="utf-8", errors="replace",
                       capture_output=capture or input_text is not None, input=input_text)
    if check and r.returncode != 0:
        if r.stdout:
            print(r.stdout)
        if r.stderr:
            print(r.stderr, file=sys.stderr)
        sys.exit(f"команда завершилась з кодом {r.returncode}")
    return r


def kubectl(*args, **kw):
    return run(["kubectl", *args], **kw)


def read_env():
    path = os.path.join(ROOT, ".env")
    if not os.path.exists(path):
        sys.exit("Немає файла .env. Скопіюйте .env.example у .env і вкажіть пароль.")
    env = {}
    for line in open(path, encoding="utf-8"):
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            env[k.strip()] = v.strip().strip('"').strip("'")
    for k in ("POSTGRES_DB", "POSTGRES_USER", "POSTGRES_PASSWORD"):
        if not env.get(k):
            sys.exit(f"У .env не задано {k}")
    return env


def check_tools():
    missing = [t for t in ("docker", "k3d", "kubectl") if shutil.which(t) is None]
    if missing:
        sys.exit("Не знайдено: " + ", ".join(missing))


def cluster_exists():
    r = run(["k3d", "cluster", "list", "-o", "json"], capture=True, quiet=True)
    try:
        return any(c.get("name") == CLUSTER for c in json.loads(r.stdout or "[]"))
    except ValueError:
        return False


def apply_generated(*create_args):
    r = kubectl(*create_args, "--dry-run=client", "-o", "yaml", capture=True, quiet=True)
    kubectl("apply", "-f", "-", input_text=r.stdout)


def http_status(url):
    try:
        with urllib.request.urlopen(url, timeout=5) as r:
            return r.status
    except urllib.error.HTTPError as e:
        return e.code
    except Exception:
        return None


def wait_http(url, timeout=180):
    t_end = time.time() + timeout
    while time.time() < t_end:
        if http_status(url) == 200:
            return
        time.sleep(2)
    sys.exit(f"{url} не відповів 200 за {timeout} с")


def build_image():
    run(["docker", "build", "-t", IMAGE, "."])
    run(["docker", "build", "-t", WORKER_IMAGE, "worker"])
    run(["k3d", "image", "import", IMAGE, WORKER_IMAGE, "-c", CLUSTER])


def seed():
    try:
        with urllib.request.urlopen(f"{WEB_URL}/consultations?limit=1", timeout=10) as r:
            total = json.loads(r.read()).get("total", 0)
    except Exception:
        total = 0
    if total < 100:
        run([sys.executable, os.path.join(ROOT, "scripts", "seed.py"), "--url", WEB_URL,
             "--n", str(100 - total)])


def cmd_up(_):
    check_tools()
    env = read_env()
    if not cluster_exists():
        run(["k3d", "cluster", "create", "--config", "k8s/k3d.yaml"])
    run(["kubectl", "config", "use-context", f"k3d-{CLUSTER}"])
    kubectl("label", "node", INFRA_NODE, "role=infra", "--overwrite")
    build_image()

    kubectl("apply", "-f", "k8s/namespace.yaml")
    apply_generated("-n", NS, "create", "secret", "generic", "db-secret",
                    f"--from-literal=POSTGRES_DB={env['POSTGRES_DB']}",
                    f"--from-literal=POSTGRES_USER={env['POSTGRES_USER']}",
                    f"--from-literal=POSTGRES_PASSWORD={env['POSTGRES_PASSWORD']}")
    apply_generated("-n", NS, "create", "configmap", "db-migrations", "--from-file=init.sql=db/init.sql")

    kubectl("apply", "-f", "k8s/db/postgres.yaml")
    kubectl("-n", NS, "rollout", "status", "statefulset/db", "--timeout=300s")
    kubectl("-n", NS, "delete", "job", "db-migrate", "--ignore-not-found")
    kubectl("apply", "-f", "k8s/db/migrate-job.yaml")
    kubectl("-n", NS, "wait", "--for=condition=complete", "job/db-migrate", "--timeout=300s")

    kubectl("apply", "-f", "k8s/web/")
    kubectl("-n", NS, "rollout", "status", "deployment/web", "--timeout=300s")

    kubectl("apply", "-f", "k8s/worker/")
    kubectl("-n", NS, "rollout", "status", "deployment/worker", "--timeout=300s")

    kubectl("apply", "-f", "k8s/monitoring/")
    for d in ("kube-state-metrics", "postgres-exporter", "prometheus"):
        kubectl("-n", NS, "rollout", "status", f"deployment/{d}", "--timeout=300s")
    kubectl("-n", "kube-system", "rollout", "status", "deployment/metrics-server", "--timeout=300s")

    wait_http(f"{WEB_URL}/healthz")
    wait_http("http://127.0.0.1:9090/-/ready")
    seed()
    kubectl("get", "nodes", "-o", "wide")
    kubectl("-n", NS, "get", "pods", "-o", "wide")
    print("\nСтенд готовий: web http://localhost:8080, Prometheus http://localhost:9090")


def cmd_image(_):
    build_image()
    for d in ("web", "worker"):
        kubectl("-n", NS, "rollout", "restart", f"deployment/{d}")
        kubectl("-n", NS, "rollout", "status", f"deployment/{d}", "--timeout=300s")


def cmd_down(_):
    run(["k3d", "cluster", "delete", CLUSTER])


def main():
    ap = argparse.ArgumentParser(description="Розгортання і видалення кластера ЛР4")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("up")
    sub.add_parser("image")
    sub.add_parser("down")
    a = ap.parse_args()
    {"up": cmd_up, "image": cmd_image, "down": cmd_down}[a.cmd](a)


if __name__ == "__main__":
    main()
