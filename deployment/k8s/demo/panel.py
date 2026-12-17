"""GNIP demo control panel: a small web server in the cluster (standard library only).

    python panel.py serve                                  # the web page and its API, port 8080
    python panel.py call snapshot --cutoff 2026-01-10T00:00 --node-dir /data/gnip/raw
                                                           # run an operation and wait (prepare script)

The demo starts from a prepared state: the history up to a cutoff is already in the pipeline
(scripts/k8s_demo_prepare.ps1), and a snapshot of that state was taken. The page then offers:
  Start     stream the events after the cutoff (the producer as a Job; its ledger skips the history)
  Speed     change the pace while it streams (GDELT time multiplier; re-read before every batch)
  Pause / Resume
  Restore   put the whole system back to the snapshot, for a reproducible next run

The snapshot and the restore stop the streaming jobs and handle each store with its own mechanism:
  Iceberg tables     tag demo_cutoff / roll back to it (streaming/jobs/demo_state.py, a Spark Job)
  Spark checkpoints  copied in MinIO (demo-snapshot/checkpoints)
  ClickHouse         BACKUP / RESTORE of the gnip database to MinIO (demo-snapshot/clickhouse)
  Kafka              its volume copied to the kafka-snapshot volume (Kafka cannot cut off its log)
  Producer ledger    a copy on the ingestion-state volume (which files count as already sent)
Everything goes through the Kubernetes API with the panel's service account (demo.yaml).
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import ssl
import sys
import threading
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

SA = Path("/var/run/secrets/kubernetes.io/serviceaccount")
API = "https://kubernetes.default.svc"
TEMPLATES = Path(os.environ.get("TEMPLATE_DIR", "/app"))
STATE = Path(os.environ.get("STATE_DIR", "/state"))        # the ingestion-state volume
DEMO = STATE / "demo"
CONTROL, STATUS = DEMO / "control.json", DEMO / "status.json"
SNAP_INFO, SNAP_LEDGER = DEMO / "snapshot.json", DEMO / "snapshot-ledger.jsonl"
LEDGER = STATE / "ingestion_ledger.jsonl"
PRODUCER = "demo-producer"
STREAMING = ["spark-bronze", "spark-silver", "spark-gold"]
SPEEDS = [60, 180, 900, 3600]
DEFAULT_SPEED = 180
CH_BACKUP = "S3('http://minio:9000/gnip-lakehouse/demo-snapshot/clickhouse', '{ak}', '{sk}')"


def now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def read_json(path: Path) -> dict | None:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def write_json(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(data), encoding="utf-8")
    os.replace(tmp, path)


# ---------------------------------------------------------------------------
# Kubernetes API (service account token; no client library)
# ---------------------------------------------------------------------------

class Kube:
    def __init__(self):
        self.ns = (SA / "namespace").read_text().strip()
        self.ctx = ssl.create_default_context(cafile=str(SA / "ca.crt"))

    def call(self, method: str, path: str, body: str | None = None,
             content_type: str = "application/json", ok404: bool = False):
        req = urllib.request.Request(API + path, method=method, data=body.encode() if body else None)
        req.add_header("Authorization", "Bearer " + (SA / "token").read_text().strip())
        if body:
            req.add_header("Content-Type", content_type)
        try:
            with urllib.request.urlopen(req, context=self.ctx, timeout=30) as r:
                raw = r.read()
                return json.loads(raw) if raw[:1] in (b"{", b"[") else raw.decode()
        except urllib.error.HTTPError as e:
            if ok404 and e.code == 404:
                return None
            raise RuntimeError(f"{method} {path}: HTTP {e.code} {e.read().decode()[:300]}") from None

    # jobs ------------------------------------------------------------------
    def create(self, yaml_text: str) -> None:
        self.call("POST", f"/apis/batch/v1/namespaces/{self.ns}/jobs", yaml_text, "application/yaml")

    def job(self, name: str) -> dict | None:
        return self.call("GET", f"/apis/batch/v1/namespaces/{self.ns}/jobs/{name}", ok404=True)

    def job_state(self, name: str) -> str | None:
        j = self.job(name)
        if j is None:
            return None
        s = j.get("status", {})
        return "succeeded" if s.get("succeeded") else "failed" if s.get("failed") else "running"

    def delete_job(self, name: str, wait: bool = True) -> None:
        self.call("DELETE", f"/apis/batch/v1/namespaces/{self.ns}/jobs/{name}?propagationPolicy=Foreground", ok404=True)
        while wait and self.job(name) is not None:
            time.sleep(2)

    def run_job(self, name: str, yaml_text: str, timeout: int) -> None:
        """Create a fresh Job and wait until it succeeds (raises with its last log lines if it fails)."""
        self.delete_job(name)
        self.create(yaml_text)
        deadline = time.time() + timeout
        while time.time() < deadline:
            state = self.job_state(name)
            if state == "succeeded":
                return
            if state == "failed":
                raise RuntimeError(f"job {name} failed: {self.job_log(name)}")
            time.sleep(3)
        raise RuntimeError(f"job {name} did not finish in {timeout} s")

    def job_log(self, name: str, lines: int = 15) -> str:
        pods = self.call("GET", f"/api/v1/namespaces/{self.ns}/pods?labelSelector=job-name%3D{name}")["items"]
        if not pods:
            return "(no pod)"
        p = pods[-1]["metadata"]["name"]
        c = pods[-1]["spec"]["containers"][0]["name"]
        return self.call("GET", f"/api/v1/namespaces/{self.ns}/pods/{p}/log?container={c}&tailLines={lines}")

    # workloads ---------------------------------------------------------------
    def scale(self, kind: str, name: str, replicas: int) -> None:
        self.call("PATCH", f"/apis/apps/v1/namespaces/{self.ns}/{kind}/{name}/scale",
                  json.dumps({"spec": {"replicas": replicas}}), "application/merge-patch+json")

    def pods(self, selector: str) -> list[str]:
        q = urllib.parse.quote(selector)
        return [p["metadata"]["name"] for p in
                self.call("GET", f"/api/v1/namespaces/{self.ns}/pods?labelSelector={q}")["items"]]

    def wait_gone(self, selector: str, timeout: int = 300) -> None:
        deadline = time.time() + timeout
        while self.pods(selector):
            if time.time() > deadline:
                raise RuntimeError(f"pods {selector} still exist after {timeout} s")
            time.sleep(2)

    def ready(self, kind: str, name: str) -> int:
        s = self.call("GET", f"/apis/apps/v1/namespaces/{self.ns}/{kind}/{name}").get("status", {})
        return s.get("readyReplicas") or 0

    def wait_ready(self, kind: str, name: str, timeout: int = 600) -> None:
        deadline = time.time() + timeout
        while self.ready(kind, name) < 1:
            if time.time() > deadline:
                raise RuntimeError(f"{kind}/{name} not ready after {timeout} s")
            time.sleep(3)


def template(name: str, values: dict) -> str:
    """A Job template from deployment/k8s/jobs (mounted from the ConfigMap) with its placeholders filled."""
    text = (TEMPLATES / name).read_text(encoding="utf-8")
    for k, v in values.items():
        text = text.replace(f"__{k}__", str(v))
    return text


def yaml_lines(items: list[str], indent: int) -> str:
    return "\n".join(" " * indent + f'- "{i}"' for i in items)


def block(script: str, indent: int) -> str:
    return "\n".join(" " * indent + line for line in script.strip().splitlines())


# ---------------------------------------------------------------------------
# ClickHouse (HTTP interface, admin user)
# ---------------------------------------------------------------------------

def clickhouse(query: str, timeout: int = 1800) -> str:
    req = urllib.request.Request("http://clickhouse:8123/", data=query.encode(), method="POST")
    req.add_header("X-ClickHouse-User", os.environ["CLICKHOUSE_ADMIN_USER"])
    req.add_header("X-ClickHouse-Key", os.environ["CLICKHOUSE_ADMIN_PASSWORD"])
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.read().decode()
    except urllib.error.HTTPError as e:
        raise RuntimeError(f"clickhouse: {e.read().decode()[:400]}") from None


def ch_backup_target() -> str:
    return CH_BACKUP.format(ak=os.environ["LAKEHOUSE_S3_ACCESS_KEY"], sk=os.environ["LAKEHOUSE_S3_SECRET_KEY"])


# ---------------------------------------------------------------------------
# Operations (one at a time, in a background thread; the page shows their steps)
# ---------------------------------------------------------------------------

class Operation:
    def __init__(self, name: str, steps: list[tuple[str, callable]]):
        self.name, self.steps = name, steps
        self.log = [{"step": s, "state": "pending"} for s, _ in steps]
        self.state, self.error, self.started, self.finished = "running", None, now(), None

    def run(self) -> None:
        try:
            for i, (_, fn) in enumerate(self.steps):
                self.log[i]["state"] = "running"
                t0 = time.time()
                fn()
                self.log[i].update(state="done", seconds=round(time.time() - t0))
            self.state = "done"
        except Exception as e:  # shown on the page; the next operation may retry
            self.state, self.error = "failed", str(e)
            for s in self.log:
                if s["state"] == "running":
                    s["state"] = "failed"
            traceback.print_exc()
        self.finished = now()

    def as_dict(self) -> dict:
        return {"name": self.name, "state": self.state, "error": self.error, "started": self.started,
                "finished": self.finished, "steps": self.log}


class Demo:
    def __init__(self):
        self.kube = Kube()
        self.op: Operation | None = None
        self.lock = threading.Lock()

    # ---- helpers -----------------------------------------------------------
    def busy(self) -> bool:
        return self.op is not None and self.op.state == "running"

    def start_op(self, name: str, steps) -> None:
        with self.lock:
            if self.busy():
                raise RuntimeError(f"{self.op.name} is still running")
            self.op = Operation(name, steps)
            threading.Thread(target=self.op.run, daemon=True).start()

    def producer_running(self) -> bool:
        return self.kube.job_state(PRODUCER) == "running"

    def stop_streaming(self) -> None:
        for d in STREAMING:
            self.kube.scale("deployments", d, 0)
        self.kube.wait_gone("app in (spark-bronze,spark-silver,spark-gold)")
        self.kube.wait_gone("spark-role=executor")

    def start_streaming(self) -> None:
        for d in STREAMING:
            self.kube.scale("deployments", d, 1)
        for d in STREAMING:
            self.kube.wait_ready("deployments", d)

    def spark_job(self, command: str) -> None:
        self.kube.run_job("spark-demo-state", template("spark-batch-job.yaml", {
            "NAME": "spark-demo-state", "EXECUTORS": 1, "EXECUTOR_CORES": 1, "EXECUTOR_MEMORY": "1g",
            "EXECUTOR_OVERHEAD": "768m", "DRIVER_LIMIT": "2560Mi",
            "APP_ARGS": yaml_lines(["/opt/app/streaming/jobs/demo_state.py", command], 12)}), timeout=1800)

    def mc_job(self, script: str) -> None:
        self.kube.run_job("demo-mc", template("demo-mc-job.yaml", {"NAME": "demo-mc", "SCRIPT": block(script, 14)}),
                          timeout=1800)

    def kafka_copy(self, script: str) -> None:
        self.kube.scale("statefulsets", "kafka", 0)
        self.kube.wait_gone("app=kafka")
        try:
            self.kube.run_job("demo-kafka-copy", template("demo-kafka-copy-job.yaml", {
                "NAME": "demo-kafka-copy", "SCRIPT": block(script, 14)}), timeout=3600)
        finally:
            self.kube.scale("statefulsets", "kafka", 1)
        self.kube.wait_ready("statefulsets", "kafka")

    # ---- operations ----------------------------------------------------------
    def snapshot(self, cutoff: str, node_dir: str) -> None:
        if self.producer_running():
            raise RuntimeError("the producer is still streaming: wait for it or restore first")

        def ledger():
            DEMO.mkdir(parents=True, exist_ok=True)
            if LEDGER.exists():
                shutil.copyfile(LEDGER, SNAP_LEDGER)
            else:
                SNAP_LEDGER.write_text("", encoding="utf-8")
            write_json(SNAP_INFO, {"taken_at": now(), "cutoff": cutoff, "node_dir": node_dir})
            write_json(CONTROL, {"speed": DEFAULT_SPEED, "paused": False})
            STATUS.unlink(missing_ok=True)

        self.start_op("snapshot", [
            ("Stop the streaming jobs", self.stop_streaming),
            ("Copy the Spark checkpoints", lambda: self.mc_job(
                "mc rm --recursive --force l/gnip-lakehouse/demo-snapshot/checkpoints/ "
                "l/gnip-lakehouse/demo-snapshot/clickhouse/ >/dev/null 2>&1 || true\n"
                "mc mirror --quiet l/gnip-lakehouse/checkpoints/ l/gnip-lakehouse/demo-snapshot/checkpoints/")),
            ("Tag the Iceberg tables", lambda: self.spark_job("snapshot")),
            ("Back up ClickHouse", lambda: clickhouse(f"BACKUP DATABASE gnip TO {ch_backup_target()}")),
            ("Copy Kafka's log", lambda: self.kafka_copy(
                "find /snapshot -mindepth 1 -delete && cp -a /kafka/. /snapshot/ && du -sh /snapshot")),
            ("Save the producer ledger", ledger),
            ("Start the streaming jobs", self.start_streaming),
        ])

    def restore(self) -> None:
        if not SNAP_INFO.exists():
            raise RuntimeError("no snapshot yet: run scripts/k8s_demo_prepare.ps1")

        def ledger():
            shutil.copyfile(SNAP_LEDGER, LEDGER)
            write_json(CONTROL, {"speed": DEFAULT_SPEED, "paused": False})
            STATUS.unlink(missing_ok=True)

        def ch_restore():
            clickhouse("DROP DATABASE IF EXISTS gnip SYNC")
            clickhouse(f"RESTORE DATABASE gnip FROM {ch_backup_target()}")

        self.start_op("restore", [
            ("Stop the producer", lambda: self.kube.delete_job(PRODUCER)),
            ("Stop the streaming jobs", self.stop_streaming),
            ("Restore Kafka's log", lambda: self.kafka_copy(
                "find /kafka -mindepth 1 -delete && cp -a /snapshot/. /kafka/ && du -sh /kafka")),
            ("Roll back the Iceberg tables", lambda: self.spark_job("restore")),
            ("Restore the Spark checkpoints", lambda: self.mc_job(
                "mc rm --recursive --force l/gnip-lakehouse/checkpoints/ >/dev/null 2>&1 || true\n"
                "mc mirror --quiet l/gnip-lakehouse/demo-snapshot/checkpoints/ l/gnip-lakehouse/checkpoints/")),
            ("Restore ClickHouse", ch_restore),
            ("Restore the producer ledger", ledger),
            ("Start the streaming jobs", self.start_streaming),
        ])

    def start(self, speed: float | None) -> None:
        info = read_json(SNAP_INFO)
        if info is None:
            raise RuntimeError("no snapshot yet: run scripts/k8s_demo_prepare.ps1")
        if self.busy():
            raise RuntimeError(f"{self.op.name} is still running")
        if self.producer_running():
            raise RuntimeError("already streaming")
        write_json(CONTROL, {"speed": speed, "paused": False})
        STATUS.unlink(missing_ok=True)
        self.kube.delete_job(PRODUCER)
        self.kube.create(template("producer-job.yaml", {
            "JOB_NAME": PRODUCER, "NODE_DIR": info["node_dir"],
            "PRODUCER_ARGS": yaml_lines(["--control", str(CONTROL), "--status", str(STATUS)], 12)}))

    def control(self, **changes) -> None:
        write_json(CONTROL, {**(read_json(CONTROL) or {"speed": DEFAULT_SPEED, "paused": False}), **changes})

    def status(self) -> dict:
        try:
            streaming = {d: self.kube.ready("deployments", d) for d in STREAMING}
            job = self.kube.job_state(PRODUCER)
        except Exception as e:  # API hiccup: show it, keep serving
            streaming, job = {"error": str(e)}, "unknown"
        return {"snapshot": read_json(SNAP_INFO), "control": read_json(CONTROL), "producer": read_json(STATUS),
                "producer_job": job, "streaming": streaming, "speeds": SPEEDS,
                "operation": self.op.as_dict() if self.op else None}


# ---------------------------------------------------------------------------
# HTTP server
# ---------------------------------------------------------------------------

def parse_speed(value) -> float | None:
    if value in (None, "max", ""):
        return None
    speed = float(value)
    if speed <= 0:
        raise ValueError("speed must be positive")
    return speed


def handler(demo: Demo):
    class H(BaseHTTPRequestHandler):
        def send(self, code: int, body, ctype="application/json"):
            data = body if isinstance(body, bytes) else json.dumps(body).encode()
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            if self.path == "/":
                self.send(200, (TEMPLATES / "index.html").read_bytes(), "text/html; charset=utf-8")
            elif self.path == "/api/status":
                self.send(200, demo.status())
            elif self.path == "/healthz":
                self.send(200, b"ok", "text/plain")
            else:
                self.send(404, {"error": "not found"})

        def do_POST(self):
            n = int(self.headers.get("Content-Length") or 0)
            body = json.loads(self.rfile.read(n) or b"{}")
            try:
                if self.path == "/api/start":
                    demo.start(parse_speed(body.get("speed", DEFAULT_SPEED)))
                elif self.path == "/api/speed":
                    demo.control(speed=parse_speed(body.get("speed")))
                elif self.path == "/api/pause":
                    demo.control(paused=True)
                elif self.path == "/api/resume":
                    demo.control(paused=False)
                elif self.path == "/api/restore":
                    demo.restore()
                elif self.path == "/api/snapshot":
                    demo.snapshot(body["cutoff"], body["node_dir"])
                else:
                    return self.send(404, {"error": "not found"})
                self.send(200, {"ok": True})
            except Exception as e:
                self.send(409, {"error": str(e)})

        def log_message(self, fmt, *args):   # no access log for the 2-second status polls
            if "/api/status" not in (args[0] if args else ""):
                sys.stderr.write("%s %s\n" % (self.log_date_time_string(), fmt % args))
    return H


def serve(port: int) -> None:
    demo = Demo()
    print(f"demo panel on :{port}", flush=True)
    ThreadingHTTPServer(("", port), handler(demo)).serve_forever()


def call(op: str, cutoff: str | None, node_dir: str | None, port: int) -> int:
    """Client for the prepare script: start an operation on the running server and wait for it."""
    base = f"http://127.0.0.1:{port}"
    body = json.dumps({"cutoff": cutoff, "node_dir": node_dir}).encode()
    try:
        urllib.request.urlopen(urllib.request.Request(f"{base}/api/{op}", data=body, method="POST"), timeout=30)
    except urllib.error.HTTPError as e:
        print(f"{op} refused: {e.read().decode()}", flush=True)
        return 1
    shown = set()
    while True:
        time.sleep(3)
        o = json.loads(urllib.request.urlopen(f"{base}/api/status", timeout=30).read())["operation"]
        for s in o["steps"]:
            key = (s["step"], s["state"])
            if s["state"] in ("done", "failed") and key not in shown:
                shown.add(key)
                print(f"  [{s['state']}] {s['step']}" + (f" ({s.get('seconds')} s)" if "seconds" in s else ""), flush=True)
        if o["state"] != "running":
            if o["error"]:
                print(f"{op} failed: {o['error']}", flush=True)
            return 0 if o["state"] == "done" else 1


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("command", choices=["serve", "call"])
    ap.add_argument("operation", nargs="?", choices=["snapshot", "restore"])
    ap.add_argument("--cutoff")
    ap.add_argument("--node-dir")
    ap.add_argument("--port", type=int, default=8080)
    a = ap.parse_args()
    if a.command == "serve":
        serve(a.port)
        return 0
    return call(a.operation, a.cutoff, a.node_dir, a.port)


if __name__ == "__main__":
    sys.exit(main())
