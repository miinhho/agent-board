"""Run a native SDK consumer against a fresh, loopback-only Agent Board."""

from contextlib import ExitStack, contextmanager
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
import zipfile
import time
from urllib.parse import parse_qs, urlsplit


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
NAMESPACE, USER, WORKER = "sdk-smoke", "sdk-consumer", "sdk-worker"
SECOND_NAMESPACE = "sdk-other"
IMAGE = "sdk:fixture"
RECONCILE_IMAGE = "sdk:lost-create-reply"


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
            argv = request.get("argv")
            watched = argv == ["sdk-cancel"]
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
            elif argv == ["sdk-check-env"]:
                if request.get("envs") != {"SDK_TEST": "yes"}:
                    self.send_error(400, "unexpected test command environment")
                    return
                exit_code = 23
            elif not watched and exit_code is None:
                self.send_error(400, "unexpected test command")
                return
            handle = secrets.token_hex(12) if run_id else None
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
                    with lock:
                        command_handles.add(handle)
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

        def do_POST(self):
            if self.path == "/execd/command":
                self.hold_command()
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
                if image == RECONCILE_IMAGE:
                    sandbox_metadata[sandbox_id] = request["metadata"]
            if image == RECONCILE_IMAGE:
                self.send_error(502, "sandbox created but response lost")
                return
            self.reply(201, sandbox_id)

        def do_GET(self):
            route = urlsplit(self.path)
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
            if route.path == "/__verify/run-started":
                self.send_response(204 if started.wait(4) else 504)
                self.end_headers()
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
            if not exists:
                self.send_error(404)
                return
            self.reply(200, sandbox_id)

        def do_DELETE(self):
            route = urlsplit(self.path)
            if route.path == "/execd/command":
                handle = parse_qs(route.query).get("id", [""])[0]
                with lock:
                    exists = handle in command_handles
                self.send_response(204 if exists else 404)
                self.end_headers()
                return
            sandbox_id = self.path.removeprefix("/v1/sandboxes/")
            with lock:
                if sandbox_id not in sandbox_ids:
                    self.send_error(404)
                    return
                sandbox_ids.remove(sandbox_id)
                sandbox_metadata.pop(sandbox_id, None)
            self.send_response(204)
            self.end_headers()

    lock = threading.Lock()
    sandbox_ids = set()
    sandbox_metadata = {}
    worker_attempts = {}
    worker_ready = threading.Condition(lock)
    command_handles = set()
    return ThreadingHTTPServer(("127.0.0.1", 0), Sandbox)


def read_startup(process, ready, logs):
    endpoint = None
    for line in process.stdout:
        logs.write(line)
        logs.flush()
        if endpoint is None:
            match = re.search(r'\bgRPC listening"? address=(127\.0\.0\.1:\d+)\b', line)
            if match:
                endpoint = match[1]
                ready.put(endpoint)
    if endpoint is None:
        ready.put(None)


@contextmanager
def running_server(binary, role, config, env):
    with config.with_suffix(".log").open("w+", encoding="utf-8") as logs, subprocess.Popen(
        [str(binary), "-role", role, "-listen", "127.0.0.1:0", "-config", str(config)],
        env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        encoding="utf-8", errors="replace",
    ) as process:
        ready = queue.SimpleQueue()
        drain = threading.Thread(target=read_startup, args=(process, ready, logs), daemon=True)
        drain.start()
        try:
            endpoint = ready.get(timeout=15)
            if endpoint is None:
                raise RuntimeError(f"Agent Board ({role}) exited before the gRPC listener started")
            yield endpoint.replace("127.0.0.1:", "localhost:")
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


def verify_peer(directory, name, command, env):
    fixture = directory / (name + (".exe" if os.name == "nt" else ""))
    subprocess.run(["go", "build", "-o", str(fixture), str(HERE / f"{name}_fixture.go")],
                   cwd=ROOT, env=env, check=True)
    subprocess.run([str(fixture), *command], env=env, timeout=60, check=True)


def main(command):
    assignment_only = command[:1] == ["--assignment-only"]
    if assignment_only:
        command = command[1:]
    with tempfile.TemporaryDirectory(prefix="agent-board-sdk-") as tmp:
        directory = Path(tmp)
        build_env = {key: value for key, value in os.environ.items()
                     if not key.startswith(("AGENT_BOARD_SDK_", "AGENT_BOARD_VERIFY_",
                                            "AGENT_BOARD_POLICY_", "AGENT_BOARD_ASSIGNMENT_"))}
        build_env["GOWORK"] = "off"
        consumer = command or go_command(directory, build_env)
        verify_peer(directory, "assignment", consumer, build_env)
        if assignment_only:
            return
        verify_peer(directory, "workspace_policy", consumer, build_env)
        expiry = dt.datetime(2100, 1, 1, microsecond=123456, tzinfo=dt.timezone.utc)
        expires_at = expiry.isoformat().replace("+00:00", "Z")
        token, worker_token = secrets.token_hex(32), secrets.token_hex(32)
        user = {"subject_id": USER, "kind": "user"}
        worker = {"subject_id": WORKER, "kind": "workload"}
        split_required = os.environ.get("AGENT_BOARD_SDK_REQUIRE_SPLIT", "")
        if split_required not in ("", "1"):
            raise ValueError("AGENT_BOARD_SDK_REQUIRE_SPLIT must be 1 when set")
        binary = directory / ("agent-board.exe" if os.name == "nt" else "agent-board")
        fixture_build = []
        windows_fixture_ca = split_required and os.name == "nt"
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
        started, disconnected = threading.Event(), threading.Event()
        with sandbox_fixture(expires_at, started, disconnected) as sandbox:
            threading.Thread(target=sandbox.serve_forever, daemon=True).start()
            try:
                tls = tls_files(directory)
                ca = directory / "ca.pem"
                base = {"tls": tls, "credentials": [
                    {"token": token, "principal": user}, {"token": worker_token, "principal": worker},
                ], "namespaces": {
                    NAMESPACE: {"members": [user, worker], "operators": [user]},
                    SECOND_NAMESPACE: {"members": [user, worker]},
                }, "inbox": {}}
                config, inbox_config = directory / "config.json", directory / "inbox.json"
                inbox_config.write_text(json.dumps({**base, "data_dir": str(directory / "inbox-data")}), encoding="utf-8")
                workloads = {NAMESPACE: {USER: {"subject_id": WORKER, "token": worker_token}}}
                delegation = secrets.token_hex(32)
                workspace_config = {
                    "url": f"http://127.0.0.1:{sandbox.server_port}", "default_image": IMAGE,
                    "allowed_images": [RECONCILE_IMAGE],
                    "allow_loopback_http": True,
                }
                card_origin = f"http://127.0.0.1:{sandbox.server_port}"
                card_endpoint = f"{card_origin}/__verify/agent"
                gateway = {"a2a_card_targets": {NAMESPACE: {"sdk-a2a-card": {
                    "card_url": f"{card_origin}/__verify/agent-card",
                    "approved_endpoints": [card_endpoint],
                    "require_streaming": True,
                }}}}
                config.write_text(json.dumps({
                    **base, "data_dir": str(directory / "data"),
                    "workspace_delegation_secret": delegation,
                    "gateway": gateway,
                    "workspace": workspace_config,
                    "execution": {"workloads": workloads},
                }), encoding="utf-8")
                # Discard ambient telemetry exporters rather than sending to a real collector.
                server_env = {key: value for key, value in os.environ.items() if not key.startswith("OTEL_")}
                if split_required:
                    ca_dir = directory / "ca-dir"
                    ca_dir.mkdir()
                    server_env.update(SSL_CERT_FILE=str(ca), SSL_CERT_DIR=str(ca_dir))
                    if windows_fixture_ca:
                        server_env["GODEBUG"] = ",".join(filter(None, [
                            server_env.get("GODEBUG"), "x509usefallbackroots=1",
                        ]))
                with ExitStack() as servers:
                    # In CI the default endpoint does not serve Execution at all:
                    # a consumer that ignores its role override must fail.
                    roles = "gateway,inbox,workspace" if split_required else "all"
                    endpoint = servers.enter_context(running_server(binary, roles, config, server_env))
                    inbox_endpoint = servers.enter_context(running_server(binary, "inbox", inbox_config, server_env))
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
                        execution_endpoint = servers.enter_context(
                            running_server(binary, "execution", execution_config, server_env)
                        )
                        execution_env["AGENT_BOARD_SDK_EXECUTION_ENDPOINT"] = execution_endpoint
                        print("Packaged consumer uses Execution-only RPC and explicit remote TLS backend links", flush=True)
                    env = {**build_env, **execution_env, "AGENT_BOARD_SDK_ENDPOINT": endpoint,
                           "AGENT_BOARD_SDK_INBOX_ENDPOINT": inbox_endpoint,
                           "AGENT_BOARD_SDK_CA": str(directory / "ca.pem"), "AGENT_BOARD_SDK_TOKEN": token,
                           "AGENT_BOARD_SDK_WORKLOAD_TOKEN": worker_token,
                           "AGENT_BOARD_VERIFY_CARD_ENDPOINT": card_endpoint,
                           "AGENT_BOARD_SDK_EXPIRY_SECONDS": str(int(expiry.timestamp())),
                           "AGENT_BOARD_SDK_EXPIRY_NANOS": str(expiry.microsecond * 1000),
                           "AGENT_BOARD_SDK_COMMAND_STARTED_URL": f"http://127.0.0.1:{sandbox.server_port}/__verify/run-started",
                           "AGENT_BOARD_SDK_WORKER_STARTED_URL": f"http://127.0.0.1:{sandbox.server_port}/__verify/worker-started"}
                    with subprocess.Popen([str(seed)], env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as fixture:
                        try:
                            env.update(json.loads(fixture.stdout.readline()))
                            subprocess.run(consumer, env=env, timeout=120, check=True)
                        finally:
                            fixture.stdin.close()
                            try:
                                fixture.wait(timeout=5)
                            except subprocess.TimeoutExpired:
                                fixture.kill()
                                fixture.wait()
                    if not started.is_set() or not disconnected.wait(4):
                        raise RuntimeError("consumer did not cancel the active Workspace command stream")
            finally:
                sandbox.shutdown()


if __name__ == "__main__":
    main(sys.argv[1:])
