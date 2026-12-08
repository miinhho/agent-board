"""Run a native SDK consumer against a fresh, loopback-only Agent Board."""

import datetime as dt
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import queue
import re
import secrets
import shutil
import subprocess
import sys
import tempfile
import threading
import time


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
TENANT, USER, WORKER = "sdk-smoke", "sdk-consumer", "sdk-worker"
IMAGE = "sdk:fixture"


def sandbox_fixture(expiry, started, disconnected):
    class Sandbox(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def reply_json(self, status, message):
            body = json.dumps(message).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def reply(self, status, sandbox_id):
            self.reply_json(status, {"id": sandbox_id, "status": {"state": "Running"}, "expiresAt": expiry})

        def hold_command(self):
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            if request.get("argv") != ["sdk-cancel"]:
                self.send_error(400, "unexpected test command")
                return
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            started.set()
            deadline = time.monotonic() + 6
            try:
                while time.monotonic() < deadline:
                    self.wfile.write(b": running\n\n")
                    time.sleep(.02)
            except ConnectionError:
                disconnected.set()

        def do_POST(self):
            if self.path == "/execd/command":
                self.hold_command()
                return
            if self.path != "/v1/sandboxes":
                self.send_error(404)
                return
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            if request.get("image", {}).get("uri") != IMAGE:
                self.send_error(400, "unexpected image")
                return
            sandbox_id = secrets.token_hex(12)
            with lock:
                sandbox_ids.add(sandbox_id)
            self.reply(201, sandbox_id)

        def do_GET(self):
            if self.path == "/__verify/run-started":
                self.send_response(204 if started.wait(4) else 504)
                self.end_headers()
                return
            if self.path == "/execd/ping":
                self.send_response(204)
                self.end_headers()
                return
            prefix, separator, _ = self.path.partition("/endpoints/")
            if separator and prefix.startswith("/v1/sandboxes/"):
                with lock:
                    exists = prefix.removeprefix("/v1/sandboxes/") in sandbox_ids
                if not exists:
                    self.send_error(404)
                    return
                self.reply_json(200, {"endpoint": f"http://127.0.0.1:{self.server.server_port}/execd"})
                return
            sandbox_id = self.path.removeprefix("/v1/sandboxes/")
            with lock:
                exists = sandbox_id in sandbox_ids
            if not exists:
                self.send_error(404)
                return
            self.reply(200, sandbox_id)

        def do_DELETE(self):
            sandbox_id = self.path.removeprefix("/v1/sandboxes/")
            with lock:
                if sandbox_id not in sandbox_ids:
                    self.send_error(404)
                    return
                sandbox_ids.remove(sandbox_id)
            self.send_response(204)
            self.end_headers()

    lock = threading.Lock()
    sandbox_ids = set()
    return ThreadingHTTPServer(("127.0.0.1", 0), Sandbox)


def read_startup(process, ready, logs):
    for line in process.stdout:
        logs.write(line)
        logs.flush()
        match = re.search(r"\b(?:msg=\")?gRPC listening\"? address=(127\.0\.0\.1:\d+)\b", line)
        if match:
            ready.put(match[1])
    ready.put(None)


def go_command(directory):
    consumer = directory / "consumer"
    consumer.mkdir()
    shutil.copyfile(HERE / "go_consumer.go", consumer / "main.go")
    module = "github.com/miinhho/agent-board"
    (consumer / "go.mod").write_text(
        f'module sdk-smoke.invalid/consumer\n\ngo 1.26.0\n\nrequire {module} v0.0.0\n'
        f'replace {module} => "{ROOT.as_posix()}"\n', encoding="utf-8",
    )
    return ["go", "-C", str(consumer), "run", "-mod=mod", "main.go"]


def main(command):
    expiry = dt.datetime(2100, 1, 1, microsecond=123456, tzinfo=dt.timezone.utc)
    expires_at = expiry.isoformat().replace("+00:00", "Z")
    token, worker_token = secrets.token_hex(32), secrets.token_hex(32)
    user = {"TenantID": TENANT, "SubjectID": USER, "Kind": "user"}
    worker = {"TenantID": TENANT, "SubjectID": WORKER, "Kind": "workload"}
    with tempfile.TemporaryDirectory(prefix="agent-board-sdk-") as tmp:
        directory = Path(tmp)
        binary = directory / ("agent-board.exe" if os.name == "nt" else "agent-board")
        build_env = {**os.environ, "GOWORK": "off"}
        subprocess.run(["go", "build", "-o", str(binary), "./cmd/agent-board"],
                       cwd=ROOT, env=build_env, check=True)
        started, disconnected = threading.Event(), threading.Event()
        with sandbox_fixture(expires_at, started, disconnected) as sandbox, (
            directory / "server.log"
        ).open("w+", encoding="utf-8") as logs:
            threading.Thread(target=sandbox.serve_forever, daemon=True).start()
            config = directory / "config.json"
            config.write_text(json.dumps({
                "data_dir": str(directory / "data"),
                "credentials": [{"token": token, "principal": user}, {"token": worker_token, "principal": worker}],
                "gateway": {"operators": [user]},
                "inbox": {},
                "workspace": {"url": f"http://127.0.0.1:{sandbox.server_port}", "default_image": IMAGE},
                "execution": {"workloads": {TENANT: {USER: {"subject_id": WORKER, "token": worker_token}}}},
            }), encoding="utf-8")
            # Discard ambient telemetry exporters so the fixture cannot send to a real collector.
            server_env = {key: value for key, value in os.environ.items() if not key.startswith("OTEL_")}
            with subprocess.Popen([str(binary), "-role", "all", "-listen", "127.0.0.1:0", "-config", str(config)],
                                  env=server_env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                  text=True, encoding="utf-8", errors="replace") as server:
                ready = queue.SimpleQueue()
                drain = threading.Thread(target=read_startup, args=(server, ready, logs), daemon=True)
                drain.start()
                try:
                    endpoint = ready.get(timeout=15)
                    if endpoint is None:
                        raise RuntimeError("Agent Board exited before listening")
                    env = {**build_env, "AGENT_BOARD_SDK_ENDPOINT": endpoint, "AGENT_BOARD_SDK_TOKEN": token,
                           "AGENT_BOARD_SDK_WORKLOAD_TOKEN": worker_token,
                           "AGENT_BOARD_SDK_EXPIRY_SECONDS": str(int(expiry.timestamp())),
                           "AGENT_BOARD_SDK_EXPIRY_NANOS": str(expiry.microsecond * 1000),
                           "AGENT_BOARD_SDK_COMMAND_STARTED_URL": f"http://127.0.0.1:{sandbox.server_port}/__verify/run-started"}
                    subprocess.run(command or go_command(directory), env=env, timeout=120, check=True)
                    if not started.is_set() or not disconnected.wait(4):
                        raise RuntimeError("consumer did not cancel the active Workspace command stream")
                finally:
                    server.terminate()
                    server.wait(timeout=10)
                    drain.join()
                    if sys.exc_info()[0] is not None:
                        logs.seek(0)
                        sys.stderr.write(logs.read())
                    sandbox.shutdown()


if __name__ == "__main__":
    main(sys.argv[1:])
