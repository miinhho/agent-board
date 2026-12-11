"""Run a native SDK consumer against a fresh, loopback-only Agent Board."""

from contextlib import ExitStack, closing, contextmanager
import datetime as dt
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import queue
import re
import secrets
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
import zipfile
import time
from urllib.parse import parse_qs, urlsplit

from a2a_fixture import INDEX_PATH, a2a_fixture, operator_config


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
NAMESPACE, USER, WORKER = "sdk-smoke", "sdk-consumer", "sdk-worker"
SECOND_NAMESPACE = "sdk-other"
IMAGE = "sdk:fixture"
RECONCILE_IMAGE = "sdk:lost-create-reply"
MANUAL_STOP_HOLD = 2**63 - 1


class LifecycleWitness:
    def __init__(self, provider_id):
        self.provider_id = provider_id
        self.gets = 0
        self.deletes = 0
        self.mode = "normal"


def install_manual_stop_hold(path):
    # Fixture-only scheduling gate. Manual claims ignore retry_at but still
    # take the real lease. The gate does not change the stop target or evidence.
    with closing(sqlite3.connect(path)) as db:
        db.executescript(f"""
            CREATE TABLE fixture_manual_stop_hold (run_id TEXT PRIMARY KEY);
            CREATE TRIGGER fixture_hold_new_stop AFTER INSERT ON execution_command_stops
            WHEN NEW.state = 'pending' AND EXISTS (
                SELECT 1 FROM fixture_manual_stop_hold WHERE run_id = NEW.run_id
            )
            BEGIN
                INSERT INTO execution_command_stop_dispatch (run_id, lease_id, lease_until, retry_at)
                VALUES (NEW.run_id, '', 0, {MANUAL_STOP_HOLD});
            END;
            CREATE TRIGGER fixture_hold_stop_retry AFTER UPDATE OF retry_at ON execution_command_stop_dispatch
            WHEN NEW.retry_at <> {MANUAL_STOP_HOLD} AND EXISTS (
                SELECT 1 FROM fixture_manual_stop_hold WHERE run_id = NEW.run_id
            )
            BEGIN
                UPDATE execution_command_stop_dispatch SET retry_at = {MANUAL_STOP_HOLD} WHERE run_id = NEW.run_id;
            END;
        """)


def sandbox_fixture(expiry, started, disconnected, *, console=False, execution_db=None):
    class RecoveryCommand:
        def __init__(self, run_id, attempt_id):
            self.run_id = run_id
            self.attempt_id = attempt_id
            self.process = subprocess.Popen(
                [sys.executable, "-I", "-c", "import time; time.sleep(600)"],
                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
            self.interrupts = 0
            self.status_drops = 0
            self.finished_at = None
            self.mode = "held"

        def interrupt(self):
            self.interrupts += 1
            if self.mode != "held" and self.process.poll() is None:
                self.process.kill()
                self.process.wait(timeout=2)
                self.finished_at = dt.datetime.now(dt.timezone.utc).isoformat()

    class FixtureServer(ThreadingHTTPServer):
        closing = False

        def server_close(self):
            with lock:
                self.closing = True
                for command in recovery_commands.values():
                    if command.process.poll() is None:
                        command.process.kill()
                    command.process.wait(timeout=2)
            super().server_close()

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
            argv = request.get("argv")
            recovery = console and argv == ["sdk-stop-recovery"]
            watched = recovery or argv == ["sdk-cancel"]
            env = request.get("envs", {})
            run_id = env.get("AGENT_BOARD_RUN_ID") if watched else None
            exit_code = 0 if argv == ["sdk-finish"] else None
            if argv == ["sdk-wait-once"]:
                run_id, attempt_id = env.get("AGENT_BOARD_RUN_ID"), env.get("AGENT_BOARD_ATTEMPT_ID")
                if not run_id or not attempt_id:
                    self.send_error(400, "worker fixture requires the Run and Attempt identity")
                    return
                with worker_ready:
                    attempts = worker_attempts.setdefault(run_id, set())
                    attempts.add(attempt_id)
                    worker_ready.notify_all()
                    if len(attempts) > 1:
                        exit_code = 0
            elif console and argv == ["sdk-retry-once"]:
                run_id = env.get("AGENT_BOARD_RUN_ID")
                attempt_id = env.get("AGENT_BOARD_ATTEMPT_ID")
                if not run_id or not attempt_id:
                    self.send_error(400, "retry fixture requires the Run and Attempt identity")
                    return
                with lock:
                    first_attempt = retry_attempts.setdefault(run_id, attempt_id)
                    exit_code = 23 if attempt_id == first_attempt else 0
            elif argv == ["sdk-check-env"]:
                if request.get("envs") != {"SDK_TEST": "yes"}:
                    self.send_error(400, "unexpected test command environment")
                    return
                exit_code = 23
            elif not watched and exit_code is None:
                self.send_error(400, "unexpected test command")
                return
            handle = secrets.token_hex(12) if run_id else None
            if recovery:
                attempt_id = env.get("AGENT_BOARD_ATTEMPT_ID")
                if not handle or not attempt_id:
                    self.send_error(400, "stop recovery requires the Run and Attempt identity")
                    return
                with lock:
                    if self.server.closing:
                        self.send_error(503)
                        return
                    recovery_commands[handle] = RecoveryCommand(run_id, attempt_id)
            if exit_code is not None:
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.end_headers()
                event = {"type": "execution_complete", "exit_code": exit_code}
                self.wfile.write(f"data: {json.dumps(event)}\n\n".encode())
                return
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            if watched:
                if handle:
                    with command_ready:
                        command_runs[handle] = run_id
                        command_ready.notify_all()
                    event = {"type": "init", "text": handle}
                    self.wfile.write(f"data: {json.dumps(event)}\n\n".encode())
                started.set()
            deadline = time.monotonic() + (15 if run_id else 6 if watched else 25)
            try:
                while time.monotonic() < deadline:
                    self.wfile.write(b": running\n\n")
                    time.sleep(.02)
            except ConnectionError:
                if watched:
                    disconnected.set()
                    if run_id:
                        with command_ready:
                            disconnected_runs.add(run_id)
                            command_ready.notify_all()

        def lifecycle_control(self, route, *, update=False):
            workspace_id = parse_qs(route.query).get("workspace_id", [""])[0]
            mode = None
            if update:
                request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                mode = request.get("mode")
                if mode not in ("retain", "offline", "normal", "absent"):
                    self.send_error(400, "unknown test lifecycle mode")
                    return
            with lock:
                witness = lifecycle_by_workspace.get(workspace_id)
                if witness is not None:
                    if mode is not None:
                        witness.mode = mode
                        if mode == "absent":
                            sandbox_ids.discard(witness.provider_id)
                    snapshot = {
                        "provider_id": witness.provider_id,
                        "gets": witness.gets,
                        "deletes": witness.deletes,
                    }
            if witness is None:
                self.send_error(404)
                return
            self.reply_json(200, snapshot)

        def stop_recovery_control(self, route, *, update=False):
            query = parse_qs(route.query)
            run_id = query.get("run_id", [""])[0]
            attempt_id = query.get("attempt_id", [""])[0]
            mode = None
            if update:
                request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                mode = request.get("mode")
                if mode not in ("interrupt", "observe", "hold-background", "release-background"):
                    self.send_error(400, "unknown stop recovery mode")
                    return
            with lock:
                matches = [
                    (handle, command) for handle, command in recovery_commands.items()
                    if (command.run_id, command.attempt_id) == (run_id, attempt_id)
                ]
                if len(matches) != 1:
                    self.send_error(404)
                    return
                handle, command = matches[0]
                if mode in ("interrupt", "observe"):
                    command.mode = mode
                snapshot = {
                    "handle": handle, "interrupts": command.interrupts,
                    "exit_code": command.process.poll(), "finished_at": command.finished_at,
                    "status_drops": command.status_drops,
                }
            with closing(sqlite3.connect(execution_db)) as db, db:
                if mode == "hold-background":
                    db.execute("INSERT INTO fixture_manual_stop_hold (run_id) VALUES (?)", (run_id,))
                elif mode == "release-background":
                    db.execute("DELETE FROM fixture_manual_stop_hold WHERE run_id = ?", (run_id,))
                    db.execute(
                        "UPDATE execution_command_stop_dispatch SET retry_at = 0 WHERE run_id = ? AND retry_at = ?",
                        (run_id, MANUAL_STOP_HOLD),
                    )
                snapshot["background_held"] = db.execute(
                    """SELECT 1 FROM execution_command_stops s
                       JOIN execution_command_stop_dispatch d ON d.run_id = s.run_id
                       WHERE s.run_id = ? AND s.attempt_id = ? AND s.state = 'pending' AND d.retry_at = ?""",
                    (run_id, attempt_id, MANUAL_STOP_HOLD),
                ).fetchone() is not None
            self.reply_json(200, snapshot)

        def do_POST(self):
            if console and self.path == "/__verify/gateway-traces":
                body = self.rfile.read(int(self.headers["Content-Length"]))
                with lock:
                    for method, marker in gateway_span_names.items():
                        gateway_rpc_counts[method] += body.count(marker)
                self.send_response(200)
                self.send_header("Content-Type", "application/x-protobuf")
                self.end_headers()
                return
            if self.path == "/execd/command":
                self.hold_command()
                return
            route = urlsplit(self.path)
            if route.path == "/__verify/sandbox-lifecycle" and console:
                self.lifecycle_control(route, update=True)
                return
            if route.path == "/__verify/stop-recovery" and console:
                self.stop_recovery_control(route, update=True)
                return
            if self.path != "/v1/sandboxes":
                self.send_error(404)
                return
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            image = request.get("image", {}).get("uri")
            if image not in (IMAGE, RECONCILE_IMAGE):
                self.send_error(400, "unexpected image")
                return
            sandbox_id = secrets.token_hex(12)
            with lock:
                sandbox_ids.add(sandbox_id)
                workspace_id = request.get("metadata", {}).get("agent-board-workspace")
                if console and workspace_id:
                    witness = LifecycleWitness(sandbox_id)
                    lifecycle_by_workspace[workspace_id] = witness
                    lifecycle_by_provider[sandbox_id] = witness
                if image == RECONCILE_IMAGE:
                    sandbox_metadata[sandbox_id] = request["metadata"]
            if image == RECONCILE_IMAGE:
                self.send_error(502, "sandbox created but response lost")
                return
            self.reply(201, sandbox_id)

        def do_GET(self):
            route = urlsplit(self.path)
            if route.path == "/__verify/sandbox-lifecycle" and console:
                self.lifecycle_control(route)
                return
            if route.path == "/__verify/agent-card":
                self.reply_json(200, {
                    "name": "SDK approved agent", "version": "1",
                    "capabilities": {"streaming": True, "pushNotifications": False},
                    "supportedInterfaces": [{
                        "url": f"http://127.0.0.1:{self.server.server_port}/__verify/agent",
                        "protocolBinding": "JSONRPC", "protocolVersion": "1.0",
                    }],
                })
                return
            if console and route.path in gateway_rpc_groups:
                with lock:
                    counts = {method: gateway_rpc_counts[method] for method in gateway_rpc_groups[route.path]}
                self.reply_json(200, counts)
                return
            if route.path in ("/__verify/run-started", "/__verify/run-stopped"):
                run_id = parse_qs(route.query).get("run_id", [""])[0]
                if route.path == "/__verify/run-started" and not run_id:
                    ready = started.wait(4)
                else:
                    with command_ready:
                        ready = command_ready.wait_for(
                            lambda: run_id in command_runs.values() if route.path.endswith("started")
                            else run_id in interrupted_runs and run_id in disconnected_runs,
                            timeout=4,
                        )
                self.send_response(204 if ready else 504)
                self.end_headers()
                return
            if route.path == "/__verify/stop-recovery" and console:
                self.stop_recovery_control(route)
                return
            status_prefix = "/execd/command/status/"
            if route.path.startswith(status_prefix):
                handle = route.path.removeprefix(status_prefix)
                with lock:
                    command = recovery_commands.get(handle)
                    if command is None:
                        self.send_error(404)
                    elif command.mode == "interrupt" and command.finished_at is not None:
                        # The exact child exited, but the provider drops the status reply.
                        command.status_drops += 1
                        self.close_connection = True
                    elif command.mode != "observe" or command.finished_at is None:
                        # An acknowledged interrupt (even after exit) may have no status receipt.
                        self.send_error(503, "exit observation unavailable")
                    else:
                        self.reply_json(200, {
                            "id": handle, "running": False, "finished_at": command.finished_at,
                        })
                return
            if route.path == "/__verify/recovery-allocations" and console:
                with lock:
                    allocations = sorted(sandbox_metadata)
                self.reply_json(200, allocations)
                return

            if route.path == "/v1/sandboxes":
                choices = parse_qs(route.query).get("metadata", [])
                wanted = parse_qs(choices[0]) if len(choices) == 1 else {}
                with lock:
                    items = [
                        {"id": sandbox_id, "status": {"state": "Running"}, "expiresAt": expiry, "metadata": metadata}
                        for sandbox_id, metadata in sandbox_metadata.items()
                        if wanted == {key: [value] for key, value in metadata.items()}
                    ]
                self.reply_json(200, {"items": items})
                return
            if route.path == "/__verify/worker-started":
                query = parse_qs(route.query)
                run_id = query.get("run_id", [""])[0]
                attempt_id = query.get("attempt_id", [""])[0]
                with worker_ready:
                    ready = worker_ready.wait_for(
                        lambda: attempt_id in worker_attempts.get(run_id, ()), timeout=4,
                    )
                self.send_response(204 if ready else 504)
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
                witness = lifecycle_by_provider.get(sandbox_id)
                if witness is not None:
                    witness.gets += 1
                offline = witness is not None and witness.mode == "offline"
            if offline:
                self.send_error(503, "provider observation unavailable")
                return
            if not exists:
                self.send_error(404)
                return
            self.reply(200, sandbox_id)

        def do_DELETE(self):
            route = urlsplit(self.path)
            if route.path == "/execd/command":
                handle = parse_qs(route.query).get("id", [""])[0]
                with command_ready:
                    run_id = command_runs.get(handle)
                    if handle in recovery_commands:
                        recovery_commands[handle].interrupt()
                    if run_id is not None:
                        interrupted_runs.add(run_id)
                        command_ready.notify_all()
                self.send_response(204 if run_id is not None else 404)
                self.end_headers()
                return
            sandbox_id = self.path.removeprefix("/v1/sandboxes/")
            with lock:
                witness = lifecycle_by_provider.get(sandbox_id)
                if witness is not None:
                    witness.deletes += 1
                if sandbox_id not in sandbox_ids:
                    self.send_error(404)
                    return
                if witness is None or witness.mode != "retain":
                    sandbox_ids.remove(sandbox_id)
                    sandbox_metadata.pop(sandbox_id, None)
            self.send_response(204)
            self.end_headers()

    lock = threading.Lock()
    sandbox_ids = set()
    sandbox_metadata = {}
    lifecycle_by_workspace, lifecycle_by_provider = {}, {}
    worker_attempts = {}
    retry_attempts = {}
    worker_ready = threading.Condition(lock)
    command_ready = threading.Condition(lock)
    command_runs, interrupted_runs, disconnected_runs = {}, set(), set()
    recovery_commands = {}
    gateway_rpc_groups = {
        "/__verify/runtime-rpcs": ("InspectCommandRevision", "InvokeCapability"),
        "/__verify/configured-grant-rpcs": ("ReadConfiguredGrantContext", "ListGrants"),
    }
    gateway_rpc_counts = dict.fromkeys((method for group in gateway_rpc_groups.values() for method in group), 0)
    gateway_span_names = {}
    for method in gateway_rpc_counts:
        name = f"gateway.v1.GatewayService/{method}".encode()
        # Match the length-delimited OTLP Span.name field, not a coincidental method substring.
        gateway_span_names[method] = bytes((0x2a, len(name))) + name
    return FixtureServer(("127.0.0.1", 0), Sandbox)


def read_startup(process, ready, logs, listeners):
    endpoints = {}
    for line in process.stdout:
        logs.write(line)
        logs.flush()
        if len(endpoints) == len(listeners):
            continue
        match = re.search(r'\b(gRPC|Gateway HTTP) listening"? address=(127\.0\.0\.1:\d+)\b', line)
        if match and match[1] in listeners:
            endpoints[match[1]] = match[2]
            if len(endpoints) == len(listeners):
                ready.put(endpoints)
    if len(endpoints) != len(listeners):
        ready.put(None)


@contextmanager
def running_server(binary, role, config, env, *, mcp=False):
    with config.with_suffix(".log").open("w+", encoding="utf-8") as logs, subprocess.Popen(
        [str(binary), "-role", role, "-listen", "127.0.0.1:0", "-config", str(config)],
        env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        encoding="utf-8", errors="replace",
    ) as process:
        ready = queue.SimpleQueue()
        listeners = {"gRPC", "Gateway HTTP"} if mcp else {"gRPC"}
        drain = threading.Thread(target=read_startup, args=(process, ready, logs, listeners), daemon=True)
        drain.start()
        try:
            endpoints = ready.get(timeout=15)
            if endpoints is None:
                raise RuntimeError(f"Agent Board ({role}) exited before all configured listeners started")
            yield endpoints["gRPC"].replace("127.0.0.1:", "localhost:"), endpoints.get("Gateway HTTP")
        finally:
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
            drain.join()
            if sys.exc_info()[0] is not None:
                logs.seek(0)
                sys.stderr.write(logs.read())


def tls_files(directory):
    # Ephemeral issuer and non-CA server leaf. Never change the host trust store.
    def openssl(*args):
        subprocess.run(["openssl", *args], cwd=directory, check=True, stdout=subprocess.DEVNULL,
                       stderr=subprocess.PIPE)

    openssl("req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes",
            "-subj", "/CN=SDK test CA", "-days", "1", "-keyout", "ca.key", "-out", "ca.pem",
            "-addext", "basicConstraints=critical,CA:TRUE", "-addext", "keyUsage=critical,keyCertSign,cRLSign")
    openssl("req", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes", "-subj",
            "/CN=localhost", "-keyout", "server.key", "-out", "server.csr")
    (directory / "extensions").write_text("subjectAltName=IP:127.0.0.1,DNS:localhost\nextendedKeyUsage=serverAuth\n")
    openssl("x509", "-req", "-in", "server.csr", "-CA", "ca.pem", "-CAkey", "ca.key", "-CAcreateserial",
            "-days", "1", "-extfile", "extensions", "-out", "server.pem")
    return {"cert": str(directory / "server.pem"), "key": str(directory / "server.key")}


def go_command(directory, env):
    consumer = directory / "consumer"
    consumer.mkdir()
    shutil.copyfile(HERE / "go_consumer.go", consumer / "main.go")
    module = "github.com/miinhho/agent-board"
    # Keep the module proxy local. Use a fresh prerelease version for each archive so
    # Go cannot satisfy the SDK dependency from a previous run's module cache.
    names = subprocess.check_output(["git", "ls-files", "--cached", "-z"], cwd=ROOT)
    names += subprocess.check_output(["git", "ls-files", "--others", "--exclude-standard", "-z", "--", "sdk/go/*.go"], cwd=ROOT)
    files = [Path(os.fsdecode(p)) for p in names.split(b"\0") if p and (ROOT / os.fsdecode(p)).is_file()]
    version = "v0.0.0-sdk-" + secrets.token_hex(8)
    proxy = directory / "proxy"
    versions = proxy / module / "@v"
    versions.mkdir(parents=True)
    (versions / f"{version}.info").write_text(json.dumps({"Version": version, "Time": "2000-01-01T00:00:00Z"}))
    shutil.copyfile(ROOT / "go.mod", versions / f"{version}.mod")
    with zipfile.ZipFile(versions / f"{version}.zip", "w", zipfile.ZIP_DEFLATED) as archive:
        for path in files:
            archive.write(ROOT / path, f"{module}@{version}/{path.as_posix()}")
    proxy_chain = proxy.as_uri() + "," + subprocess.check_output(["go", "env", "GOPROXY"], text=True).strip()
    package_env = {**env, "GOPROXY": proxy_chain, "GONOSUMDB": module}
    (consumer / "go.mod").write_text(
        f'module sdk-smoke.invalid/consumer\n\ngo 1.26.0\n\nrequire {module} {version}\n', encoding="utf-8",
    )
    binary = consumer / ("sdk-consumer.exe" if os.name == "nt" else "sdk-consumer")
    subprocess.run(["go", "build", "-mod=mod", "-o", str(binary), "main.go"],
                   cwd=consumer, env=package_env, check=True)
    return [str(binary)]


def verify_workspace_policy(directory, command, env):
    fixture = directory / ("workspace-policy.exe" if os.name == "nt" else "workspace-policy")
    subprocess.run(["go", "build", "-o", str(fixture), str(HERE / "workspace_policy_fixture.go")],
                   cwd=ROOT, env=env, check=True)
    subprocess.run([str(fixture), *command], env=env, timeout=60, check=True)


def main(command, *, console=False):
    expiry = dt.datetime(2100, 1, 1, microsecond=123456, tzinfo=dt.timezone.utc)
    expires_at = expiry.isoformat().replace("+00:00", "Z")
    token, worker_token = secrets.token_hex(32), secrets.token_hex(32)
    user = {"subject_id": USER, "kind": "user"}
    worker = {"subject_id": WORKER, "kind": "workload"}
    guest = {"subject_id": "console-guest", "kind": "user"}
    guest_token = secrets.token_hex(32)
    replacement = {"subject_id": "console-runtime-operator", "kind": "user"}
    replacement_token = secrets.token_hex(32)
    split_required = os.environ.get("AGENT_BOARD_SDK_REQUIRE_SPLIT", "")
    if split_required not in ("", "1"):
        raise ValueError("AGENT_BOARD_SDK_REQUIRE_SPLIT must be 1 when set")
    with tempfile.TemporaryDirectory(prefix="agent-board-sdk-") as tmp:
        directory = Path(tmp)
        binary = directory / ("agent-board.exe" if os.name == "nt" else "agent-board")
        build_env = {key: value for key, value in os.environ.items()
                     if not key.startswith(("AGENT_BOARD_SDK_", "AGENT_BOARD_VERIFY_", "AGENT_BOARD_POLICY_"))}
        build_env["GOWORK"] = "off"
        consumer = command or go_command(directory, build_env)
        if not console:
            verify_workspace_policy(directory, consumer, build_env)
        fixture_build = []
        trust_fixture_ca = console or split_required
        windows_fixture_ca = trust_fixture_ca and os.name == "nt"
        if windows_fixture_ca:
            trust_file = "fixture_trust_windows.go"
            overlay = directory / "trust-overlay.json"
            overlay.write_text(json.dumps({"Replace": {
                str(ROOT / "cmd" / "agent-board" / trust_file): str(HERE / trust_file)
            }}), encoding="utf-8")
            fixture_build = ["-overlay", str(overlay), "-tags", "sdk_fixture"]
        subprocess.run(["go", "build", *fixture_build, "-o", str(binary), "./cmd/agent-board"],
                       cwd=ROOT, env=build_env, check=True)
        seed = directory / ("seed.exe" if os.name == "nt" else "seed")
        subprocess.run(["go", "build", "-o", str(seed), str(HERE / "seed.go")], cwd=ROOT, env=build_env, check=True)
        execution_data = directory / ("execution-data" if split_required else "data")
        execution_db = execution_data / "execution.sqlite"
        console_fixtures = {}
        if console:
            # Compile before the browser's fixture trust replaces the ambient CA settings.
            inbox_browser_fixture = directory / ("inbox-fixture.exe" if os.name == "nt" else "inbox-fixture")
            subprocess.run(["go", "test", "-c", "-o", str(inbox_browser_fixture), "./internal/app"],
                           cwd=ROOT, env=build_env, check=True)
            execution_data.mkdir()
            console_fixtures = json.loads(subprocess.check_output(
                [str(seed), "--admission-history", str(execution_db)],
                env=build_env, timeout=15,
            ))
            console_fixtures["AGENT_BOARD_VERIFY_SELECTED_INBOX_BINARY"] = str(inbox_browser_fixture)
            install_manual_stop_hold(execution_db)
        started, disconnected = threading.Event(), threading.Event()
        with sandbox_fixture(
            expires_at, started, disconnected, console=console, execution_db=execution_db,
        ) as sandbox, ExitStack() as fixtures:
            threading.Thread(target=sandbox.serve_forever, daemon=True).start()
            try:
                tls = tls_files(directory)
                ca = directory / "ca.pem"
                base = {"tls": tls, "credentials": [
                    {"token": token, "principal": user}, {"token": worker_token, "principal": worker},
                    {"token": guest_token, "principal": guest},
                ], "namespaces": {
                    NAMESPACE: {"members": [user, worker, guest], "operators": [user]},
                    SECOND_NAMESPACE: {"members": [user, worker]},
                }, "inbox": {}}
                if console:
                    base["credentials"].append({"token": replacement_token, "principal": replacement})
                    base["namespaces"][NAMESPACE]["members"].append(replacement)
                    base["namespaces"][NAMESPACE]["operators"].append(replacement)
                config, inbox_config = directory / "config.json", directory / "inbox.json"
                inbox_config.write_text(json.dumps({**base, "data_dir": str(directory / "inbox-data")}), encoding="utf-8")
                if console:
                    # The primary admits this scope; the Inbox endpoint's GetCaller does not.
                    base["namespaces"]["sdk-signout-origin"] = {"members": [user], "operators": [user]}
                workloads = {NAMESPACE: {USER: {"subject_id": WORKER, "token": worker_token}}}
                delegation = secrets.token_hex(32)
                mcp_paths = {
                    "console-mcp": "/__verify/console-mcp",
                    "console-mcp-legacy": "/__verify/console-mcp-legacy",
                } if console else {}
                gateway = {"http_listen": "127.0.0.1:0", "mcp_paths": {
                    path: {"namespace": NAMESPACE, "virtual_server_id": publication}
                    for publication, path in mcp_paths.items()
                }} if console else {}
                if console:
                    a2a_origin, a2a_gateways = fixtures.enter_context(a2a_fixture(tls, ca))
                    gateway.update(operator_config(a2a_origin, NAMESPACE, "initial"))
                    registrations = []
                    for revision in ("r1", "r2"):
                        artifact = ROOT / "internal" / "toolruntime" / "testdata" / f"inspection-{revision}.wasm"
                        digest = sha256(artifact.read_bytes()).hexdigest()
                        # Artifact.Revision hashes the mode, entry point, digest and empty credential reference.
                        command_revision = sha256(f"wasm-handler-v1\0fixed_marker\0{digest}\0".encode()).hexdigest()
                        policy = {
                            "id": "registered-marker", "revision": command_revision, "namespaces": [NAMESPACE],
                            "input_schema": {"type": "object", "additionalProperties": False},
                            "output_schema": {"type": "object", "properties": {"marker": {"type": "string"}},
                                              "required": ["marker"], "additionalProperties": False},
                        }
                        registrations.append({
                            "namespace": NAMESPACE, "policy": policy,
                            "capability_id": "runtime-marker", "capability_revision": revision,
                            "artifact": {"path": str(artifact), "sha256": digest, "runtime": "wasm-handler-v1",
                                         "handler": "fixed_marker"},
                        })
                    gateway["registered_runtimes"] = registrations
                workspace_config = {
                    "url": f"http://127.0.0.1:{sandbox.server_port}", "default_image": IMAGE,
                    "allowed_images": [RECONCILE_IMAGE],
                    "allow_loopback_http": True,
                }
                card_origin = f"http://127.0.0.1:{sandbox.server_port}"
                card_endpoint = f"{card_origin}/__verify/agent"
                gateway["a2a_card_targets"] = {NAMESPACE: {"sdk-a2a-card": {
                    "card_url": f"{card_origin}/__verify/agent-card",
                    "approved_endpoints": [card_endpoint],
                    "require_streaming": True,
                }}}
                config.write_text(json.dumps({
                    **base, "data_dir": str(directory / "data"),
                    "workspace_delegation_secret": delegation,
                    "gateway": gateway,
                    "workspace": workspace_config,
                    "execution": {"workloads": workloads},
                }), encoding="utf-8")
                # Discard ambient telemetry exporters rather than sending to a real collector.
                server_env = {key: value for key, value in os.environ.items() if not key.startswith("OTEL_")}
                fixture_trust = {}
                if trust_fixture_ca:
                    ca_dir = directory / "ca-dir"
                    ca_dir.mkdir()
                    fixture_trust.update(SSL_CERT_FILE=str(ca), SSL_CERT_DIR=str(ca_dir))
                    if windows_fixture_ca:
                        fixture_trust["GODEBUG"] = ",".join(filter(None, [
                            server_env.get("GODEBUG"), "x509usefallbackroots=1",
                        ]))
                    server_env.update(fixture_trust)
                gateway_env = server_env
                if console:
                    gateway_env = {
                        **server_env,
                        "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT": f"http://127.0.0.1:{sandbox.server_port}/__verify/gateway-traces",
                        "OTEL_TRACES_SAMPLER": "always_on",
                        "OTEL_BSP_SCHEDULE_DELAY": "50",
                    }
                with ExitStack() as servers:
                    # In CI the default endpoint does not serve Execution at all:
                    # a consumer that ignores its role override must fail.
                    roles = "gateway,inbox,workspace" if split_required else "all"
                    endpoint, mcp_address = servers.enter_context(
                        running_server(binary, roles, config, gateway_env, mcp=console)
                    )
                    if console:
                        for name in ("replacement", "replica"):
                            a2a_config = directory / f"a2a-{name}.json"
                            # The replica shares the primary registry and task handles so
                            # a crossing cannot fail merely because the task is missing.
                            shares_primary = name == "replica"
                            a2a_config.write_text(json.dumps({
                                **base, "data_dir": str(directory / ("data" if shares_primary else "a2a-replacement")),
                                "gateway": {"http_listen": "127.0.0.1:0", **operator_config(
                                    a2a_origin, NAMESPACE, "initial" if shares_primary else "replacement",
                                )},
                            }), encoding="utf-8")
                            grpc_address, a2a_gateways[name] = servers.enter_context(
                                running_server(binary, "gateway", a2a_config, server_env, mcp=True)
                            )
                            if not shares_primary:
                                replacement_endpoint = grpc_address
                        a2a_gateways["initial"] = mcp_address
                    inbox_endpoint, _ = servers.enter_context(running_server(binary, "inbox", inbox_config, server_env))
                    execution_env = {}
                    if split_required:
                        execution_config = directory / "execution.json"
                        execution_config.write_text(json.dumps({
                            **base, "data_dir": str(execution_data),
                            "workspace_delegation_secret": delegation,
                            "execution": {
                                "workloads": workloads,
                                "inbox_address": f"tls://{endpoint}",
                                "workspace_address": f"tls://{endpoint}",
                            },
                        }), encoding="utf-8")
                        execution_endpoint, _ = servers.enter_context(
                            running_server(binary, "execution", execution_config, server_env)
                        )
                        execution_env["AGENT_BOARD_SDK_EXECUTION_ENDPOINT"] = execution_endpoint
                        print("Packaged consumer uses Execution-only RPC and explicit remote TLS backend links", flush=True)
                    env = {**build_env, **execution_env, **console_fixtures, "AGENT_BOARD_SDK_ENDPOINT": endpoint,
                           "AGENT_BOARD_SDK_INBOX_ENDPOINT": inbox_endpoint,
                           "AGENT_BOARD_SDK_CA": str(directory / "ca.pem"), "AGENT_BOARD_SDK_TOKEN": token,
                           "AGENT_BOARD_SDK_WORKLOAD_TOKEN": worker_token,
                           "AGENT_BOARD_VERIFY_GUEST_TOKEN": guest_token,
                           "AGENT_BOARD_VERIFY_CARD_ENDPOINT": card_endpoint,
                           "AGENT_BOARD_SDK_EXPIRY_SECONDS": str(int(expiry.timestamp())),
                           "AGENT_BOARD_SDK_EXPIRY_NANOS": str(expiry.microsecond * 1000),
                           "AGENT_BOARD_SDK_COMMAND_STARTED_URL": f"http://127.0.0.1:{sandbox.server_port}/__verify/run-started",
                           "AGENT_BOARD_SDK_WORKER_STARTED_URL": f"http://127.0.0.1:{sandbox.server_port}/__verify/worker-started"}
                    if console:
                        env["AGENT_BOARD_VERIFY_CONSOLE"] = "1"
                        env["AGENT_BOARD_VERIFY_RUNTIME_OPERATOR_TOKEN"] = replacement_token
                        env["AGENT_BOARD_VERIFY_RUNTIME_REVISIONS"] = json.dumps({
                            item["capability_revision"]: item["policy"]["revision"] for item in registrations
                        })
                        env["AGENT_BOARD_VERIFY_MCP_ORIGIN"] = f"https://{mcp_address}"
                        env["AGENT_BOARD_VERIFY_MCP_PATHS"] = json.dumps({NAMESPACE: mcp_paths})
                        env.update(fixture_trust)
                        env["AGENT_BOARD_VERIFY_A2A_ORIGIN"] = a2a_origin
                        env["AGENT_BOARD_VERIFY_A2A_INDEX_PATH"] = INDEX_PATH
                        env["AGENT_BOARD_VERIFY_A2A_REPLACEMENT"] = replacement_endpoint
                        recovery_config = directory / "workspace-recovery.json"
                        recovery_config.write_text(json.dumps({
                            **base, "data_dir": str(directory / "workspace-recovery-data"),
                            "workspace": workspace_config,
                        }), encoding="utf-8")
                        env["AGENT_BOARD_VERIFY_BINARY"] = str(binary)
                        env["AGENT_BOARD_VERIFY_WORKSPACE_CONFIG"] = str(recovery_config)
                    with subprocess.Popen([str(seed)], env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as fixture:
                        try:
                            env.update(json.loads(fixture.stdout.readline()))
                            subprocess.run(consumer, env=env,
                                           timeout=480 if console else 120, check=True)
                        finally:
                            fixture.stdin.close()
                            try:
                                fixture.wait(timeout=5)
                            except subprocess.TimeoutExpired:
                                fixture.kill()
                                fixture.wait()
                    if not console and (not started.is_set() or not disconnected.wait(4)):
                        raise RuntimeError("consumer did not cancel the active Workspace command stream")
            finally:
                sandbox.shutdown()


if __name__ == "__main__":
    args = sys.argv[1:]
    if args[:1] == ["--console"]:
        if len(args) == 1:
            sys.exit("--console requires a Playwright command")
        main(args[1:], console=True)
    else:
        main(args)
