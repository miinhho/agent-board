#!/usr/bin/env python3
"""Exercise the Bash/owner seam with a synthetic owner and real loopback forwards."""

import http.server
import json
import os
from pathlib import Path
import shutil
import secrets
import signal
import socket
import subprocess
import sys
import tempfile
import time
import unittest
import urllib.request


CANCEL_CASE = "TestLiveOpenSandboxCancelRunProcess"
WAITPOINT_CASE = "TestLiveOpenSandboxWaitpointAcrossRestart"
COMBINED_CASE = f"{WAITPOINT_CASE}/split=false"
SPLIT_CASE = f"{WAITPOINT_CASE}/split=true"
SERVER = "opensandbox-server"
INGRESS = "opensandbox-ingress-gateway"


def require_closed(endpoint):
    host, port = endpoint.read_text().split(":")
    try:
        with socket.create_connection((host, int(port)), timeout=1):
            raise AssertionError(f"{endpoint.name} listener survived")
    except ConnectionRefusedError:
        pass


def owner(args):
    scratch, script, charts = args
    scratch = Path(scratch)
    state = Path(os.environ["FIXTURE_STATE"])
    mode = os.environ["FIXTURE_MODE"]
    run = "ab-open-" + secrets.token_hex(12)
    node = secrets.token_hex(32)
    bridge = secrets.token_hex(32)
    gateway = {"two": "127.0.0.3"}.get(state.name, "127.0.0.2")
    guest = f"agent-board-opensandbox-waitpoint:{run}"
    (state / "cluster-name").write_text(run)
    (state / "gateway").write_text(gateway)
    image = state / "guest-image"
    cluster = state / "cluster"
    network = state / "network"
    volume = state / "volume"
    child = None

    def forward_term(*_):
        if child is not None:
            child.terminate()

    signal.signal(signal.SIGTERM, forward_term)
    try:
        if mode == "existing-image":
            image.write_text(guest)
            print("refusing to replace existing guest tag", file=sys.stderr)
            return 1
        network.write_text(bridge)
        if mode == "existing":
            (state / "foreign-node").write_text(run)
            print("refusing to use existing cluster", file=sys.stderr)
            return 1
        cluster.write_text(node)
        volume.write_text(secrets.token_hex(32))
        if mode == "partial-create":
            return 23
        with socket.socket() as api:
            api.bind(("127.0.0.1", 0))
            api.listen()
            host, port = api.getsockname()
            address = f"{host}:{port}"
            (state / "api").write_text(address)
            kubeconfig = scratch / "kubeconfig"
            kubeconfig.write_text(f"https://{address}")
            kubeconfig.chmod(0o600)
            child = subprocess.Popen(["bash", script, "--deploy", charts], env={
                **os.environ, "OPEN_SANDBOX_SCRATCH": str(scratch),
                "OPEN_SANDBOX_RUN": run, "OPEN_SANDBOX_NETWORK_ID": bridge,
                "OPEN_SANDBOX_CONTROL": gateway, "OPEN_SANDBOX_NODE_ID": node,
                "OPEN_SANDBOX_API": address, "OPEN_SANDBOX_GUEST": guest,
            })
            status = child.wait()
            # Check the shell has actually stopped its children before
            # releasing the API socket or tearing down the fake infrastructure.
            if mode == "signal":
                assert (state / "test-stopped").is_file()
            for service in (INGRESS, SERVER):
                endpoint = state / service
                if endpoint.exists():
                    require_closed(endpoint)
    finally:
        cleanup_failed = False
        if cluster.exists():
            (state / "cluster-delete-attempted").touch()
            if mode in {"fail-both", "fail-delete"}:
                print("could not terminate K3s node", file=sys.stderr)
                cleanup_failed = True
            else:
                cluster.unlink()
            volume.unlink()
            (state / "node-archive").unlink(missing_ok=True)
        if network.exists():
            (state / "network-delete-attempted").touch()
            if mode == "fail-both":
                print("could not remove owned bridge", file=sys.stderr)
                cleanup_failed = True
            else:
                network.unlink()
        if mode != "existing-image":
            image.unlink(missing_ok=True)
        shutil.rmtree(scratch)
    return status or int(cleanup_failed)


def stub(tool, args):
    state = Path(os.environ["FIXTURE_STATE"])
    mode = os.environ["FIXTURE_MODE"]
    kubeconfig = Path(os.environ.get("KUBECONFIG", ""))
    cluster = state / "cluster"
    image = state / "guest-image"
    node_archive = state / "node-archive"
    imported = state / "guest-imported"

    def fetch(url):
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open(url, timeout=2) as response:
            return response.read().decode()

    def identity(service):
        return f"{state.name}/{service}"

    def connected():
        assert kubeconfig.read_text() == "https://" + (state / "api").read_text(), "Kubernetes API URL points to the wrong run"
        assert kubeconfig.stat().st_mode & 0o077 == 0

    def guest_tag():
        return f"agent-board-opensandbox-waitpoint:{(state / 'cluster-name').read_text()}"

    def server_node():
        return cluster.read_text()

    def verify_tls(purpose, address):
        ca, cert, key = (Path(os.environ[f"AGENT_BOARD_TEST_{purpose}_{field}"]) for field in ("CA", "CERT", "KEY"))
        assert key.stat().st_mode & 0o077 == 0
        subprocess.run(["openssl", "verify", "-CAfile", ca, "-verify_ip", address, cert], check=True, stdout=subprocess.DEVNULL)
        other = os.environ[f"AGENT_BOARD_TEST_{'INTERNAL' if purpose == 'CONTROL' else 'CONTROL'}_CA"]
        rejected = subprocess.run(["openssl", "verify", "-CAfile", other, cert], capture_output=True)
        assert rejected.returncode != 0, "control and internal TLS trust must be distinct"

    def test_result(name, action):
        print(json.dumps({"Test": name, "Action": action, "Output": f"fixture result: {action} {name}\n"}))

    match tool, args:
        case "curl", _ if "-o" in args:
            shutil.copyfile(__file__, args[args.index("-o") + 1])
        case "curl", _:
            print(fetch(args[-1]))
        case "sha256sum", _:
            sys.stdin.read()
        case "tar", _:
            helm = Path(args[args.index("-C") + 1]) / "helm"
            shutil.copyfile(__file__, helm)
            helm.chmod(0o700)
        case "docker", ["exec", node, "crictl", "pull", _]:
            assert node == server_node()
        case "docker", ["buildx", "build", "--load", "--platform", "linux/amd64", "--build-arg", base, "--label", label, "--tag", tag, directory]:
            assert base == "BASE_IMAGE=" + os.environ["AGENT_BOARD_TEST_CANCEL_IMAGE"]
            assert label == f"agent-board.opensandbox-test={(state / 'cluster-name').read_text()}"
            assert tag == guest_tag()
            assert cluster.is_file() and (state / "api-ready").is_file()
            build_context = Path(directory)
            assert {item.name for item in build_context.iterdir()} == {
                "Dockerfile", "control-ca.pem", "execution.binpb", "grpcurl", "waitpoint.sh"
            }, "guest Docker build context contains credentials or missing inputs"
            assert (build_context / "control-ca.pem").read_bytes() == Path(os.environ["AGENT_BOARD_TEST_CONTROL_CA"]).read_bytes()
            image.write_text(tag)
            if mode == "build-fails":
                return 46
        case "docker", ["image", "save", "--output", archive, tag]:
            connected()
            assert tag == guest_tag() == image.read_text()
            assert Path(archive).parent == kubeconfig.parent
            Path(archive).write_text(tag)
        case "docker", ["cp", archive, destination]:
            assert destination == f"{server_node()}:/tmp/agent-board-waitpoint-image.tar"
            node_archive.write_text(Path(archive).read_text())
        case "docker", ["exec", node, "ctr", "--namespace", "k8s.io", "images", "import", archive]:
            assert node == server_node() and archive == "/tmp/agent-board-waitpoint-image.tar"
            imported.write_text("docker.io/library/" + node_archive.read_text())
        case "docker", ["exec", node, "rm", archive]:
            assert node == server_node() and archive == "/tmp/agent-board-waitpoint-image.tar"
            node_archive.unlink()
        case "docker", ["exec", node, "crictl", "inspecti", tag]:
            assert node == server_node() and tag == imported.read_text()
            if mode == "missing-cri-image":
                return 48
            transient = state / "guest-delayed"
            if mode == "delayed-cri-image" and not transient.exists():
                transient.touch()
                return 48
            (state / "guest-available").touch()
        case "kubectl", ["--request-timeout=5s", "get", "--raw=/readyz"]:
            connected()
            host, port = (state / "api").read_text().split(":")
            with socket.create_connection((host, int(port)), timeout=1):
                (state / "api-ready").touch()
        case "kubectl", ["-n", _, "port-forward", "--address", address, service, mapping]:
            connected()
            assert address == "127.0.0.1" and mapping == ":80"
            service = service.removeprefix("svc/")
            if service == INGRESS:
                assert (state / "ingress-available").is_file()
            else:
                assert service == SERVER and (state / "server-available").is_file()
            if service == SERVER and mode == "forward-fails":
                print("synthetic port-forward failure", file=sys.stderr)
                return 47

            class Handler(http.server.BaseHTTPRequestHandler):
                def do_GET(self):
                    if self.path != ("/status.ok" if service == INGRESS else "/health"):
                        self.send_error(404)
                        return
                    self.send_response(200)
                    self.end_headers()
                    self.wfile.write(identity(service).encode())

                def log_message(self, *_):
                    pass

            with http.server.HTTPServer((address, 0), Handler) as server:
                host, port = server.server_address
                (state / service).write_text(f"{host}:{port}")
                print(f"Forwarding from {host}:{port} -> 8080", flush=True)
                server.serve_forever()
        case "kubectl", ["-n", _, "wait", _, "deployment", deployment, *flags]:
            connected()
            if deployment == INGRESS:
                (state / "ingress-available").touch()
            else:
                assert deployment == "--all" and (state / "ingress-advertised").is_file()
                (state / "server-available").touch()
        case "kubectl", _:
            connected()
            if args[2:3] == ["create"]:
                key, = [arg.removeprefix("--from-file=api-key=") for arg in args if arg.startswith("--from-file=api-key=")]
                assert Path(key).read_text() == os.environ["AGENT_BOARD_TEST_OPENSANDBOX_KEY"]
                assert Path(key).stat().st_mode & 0o077 == 0
        case "helm", ["-n", _, "install", "server", *flags]:
            connected()
            host, = [arg.split("=", 1)[1] for arg in flags if arg.startswith("server.gateway.host=")]
            assert host == (state / INGRESS).read_text()
            assert fetch(f"http://{host}/status.ok") == identity(INGRESS)
            (state / "ingress-advertised").write_text(host)
        case "helm", _:
            connected()
            assert (state / "api-ready").is_file() and (state / "guest-available").is_file()
        case "go", ["build", "-o", binary, "./internal/testharness/opensandbox"]:
            shutil.copyfile(__file__, binary)
            Path(binary).chmod(0o700)
        case "go", ["build", "-o", binary, "./cmd/agent-board"]:
            assert binary == os.environ["AGENT_BOARD_TEST_BINARY"]
            Path(binary).touch(mode=0o700)
        case "go", ["run", "internal/app/testdata/opensandbox/descriptor.go"]:
            print("synthetic descriptor")
        case "go", ["install", "github.com/fullstorydev/grpcurl/cmd/grpcurl@v1.9.3"]:
            assert os.environ["GOOS"] == "linux" and os.environ["GOARCH"] == "amd64" and os.environ["CGO_ENABLED"] == "0"
            (Path(os.environ["GOBIN"]) / "grpcurl").touch(mode=0o700)
        case "go", ["test", *flags]:
            assert f"^({CANCEL_CASE}|{WAITPOINT_CASE})$" in flags and "-json" in flags
            assert (state / "guest-available").is_file()
            assert os.environ["AGENT_BOARD_TEST_WAITPOINT_IMAGE"] == "docker.io/library/" + guest_tag()
            gateway = (state / "gateway").read_text()
            assert os.environ["AGENT_BOARD_TEST_CONTROL_HOST"] == os.environ["AGENT_BOARD_TEST_CONTROL_BIND_HOST"] == gateway
            assert len(os.environ["AGENT_BOARD_TEST_PROGRAM_TOKEN"]) == 64
            assert os.environ["AGENT_BOARD_TEST_PROGRAM_TOKEN"] != os.environ["AGENT_BOARD_TEST_OPENSANDBOX_KEY"]
            verify_tls("CONTROL", gateway)
            verify_tls("INTERNAL", "127.0.0.1")
            assert os.environ["AGENT_BOARD_TEST_OPENSANDBOX_ALLOW_LOOPBACK_HTTP"] == "true"
            url = os.environ["AGENT_BOARD_TEST_OPENSANDBOX_URL"]
            assert url == "http://" + (state / SERVER).read_text()
            assert fetch(url + "/health") == identity(SERVER)
            assert fetch("http://" + (state / "ingress-advertised").read_text() + "/status.ok") == identity(INGRESS)

            if mode == "signal":
                def interrupted(*_):
                    (state / "test-stopped").touch()
                    sys.exit(0)

                signal.signal(signal.SIGTERM, interrupted)
            (state / "test-ready").touch()
            if mode == "signal":
                signal.pause()
            cancel_action = {"fail-both": "fail", "skip": "skip"}.get(mode, "pass")
            test_result(CANCEL_CASE, cancel_action)
            test_result(COMBINED_CASE, "pass")
            if mode != "absent-split":
                test_result(SPLIT_CASE, "skip" if mode == "skip-split" else "pass")
            test_result(WAITPOINT_CASE, "pass")
            return 31 if cancel_action == "fail" else 0
        case _:
            raise AssertionError(f"unexpected command: {tool} {args}")
    return 0


def wait_for(marker, process=None):
    deadline = time.monotonic() + 8
    while not marker.exists():
        if process and process.poll() is not None:
            raise AssertionError(f"harness exited before {marker.name}: {process.communicate()[0]}")
        if time.monotonic() >= deadline:
            raise AssertionError(f"timed out waiting for {marker.name}")
        time.sleep(0.03)


class HarnessTest(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.bin = self.root / "bin"
        self.bin.mkdir()
        shim = self.bin / "shim"
        shutil.copyfile(__file__, shim)
        shim.chmod(0o700)
        for name in ("curl", "sha256sum", "tar", "docker", "go"):
            (self.bin / name).symlink_to(shim)
        (self.root / "charts").mkdir()

    def launch(self, name, mode):
        state = self.root / name
        state.mkdir()
        scratch = state / "scratch"
        scratch.mkdir()
        env = {**os.environ, "FIXTURE_STATE": str(state), "FIXTURE_MODE": mode, "TMPDIR": str(scratch),
               "PATH": f"{self.bin}:{os.environ['PATH']}"}
        if mode == "concurrent":
            env.update(AGENT_BOARD_OPENSANDBOX_READY_FILE=str(state / "ready.json"),
                       AGENT_BOARD_OPENSANDBOX_RELEASE_FILE=str(self.root / "release"))
        process = subprocess.Popen(
            ["bash", Path(__file__).resolve().with_name("test-opensandbox.sh"), self.root / "charts"],
            cwd=Path(__file__).resolve().parents[1],
            env=env,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, start_new_session=True,
        )
        self.addCleanup(self.stop, process)
        return state, process

    @staticmethod
    def stop(process):
        if process.poll() is None:
            process.terminate()
            try:
                process.communicate(timeout=5)
            except subprocess.TimeoutExpired:
                os.killpg(process.pid, signal.SIGKILL)
                process.communicate(timeout=5)
        else:
            process.stdout.close()

    def check_result(self, state, process, status, cluster_removed=True, network_removed=True, image_removed=True):
        output, _ = process.communicate(timeout=12)
        self.assertEqual(process.returncode, status, output)
        self.assertEqual(list((state / "scratch").iterdir()), [], output)
        self.assertEqual((state / "cluster").exists(), not cluster_removed, output)
        self.assertEqual((state / "network").exists(), not network_removed, output)
        self.assertFalse((state / "volume").exists(), output)
        self.assertEqual((state / "guest-image").exists(), not image_removed, output)
        for service in ("api", INGRESS, SERVER):
            endpoint = state / service
            if endpoint.exists():
                require_closed(endpoint)
        return output

    def test_concurrent_runs_have_distinct_live_endpoints(self):
        runs = [self.launch(name, "concurrent") for name in ("one", "two")]
        endpoints, bridges, gateways = set(), set(), set()
        for state, process in runs:
            marker = state / "ready.json"
            wait_for(marker, process)
            ready = json.loads(marker.read_text())
            self.assertFalse((state / "test-ready").exists(), "ran before the shared release")
            self.assertEqual(ready["bridge"], (state / "network").read_text())
            self.assertEqual(ready["gateway"], (state / "gateway").read_text())
            for key, service in (("api", "api"), ("ingress", INGRESS), ("server", SERVER)):
                self.assertEqual(ready[key], (state / service).read_text())
                host, port = ready[key].split(":")
                with socket.create_connection((host, int(port)), timeout=1):
                    endpoints.add(ready[key])
            bridges.add(ready["bridge"])
            gateways.add(ready["gateway"])
        self.assertEqual(len(endpoints), 6)
        self.assertEqual(len(bridges), 2)
        self.assertEqual(len(gateways), 2)
        (self.root / "release").touch()
        for state, process in runs:
            self.assertIn("fixture result: pass", self.check_result(state, process, 0))

    def test_cleanup_failures_do_not_mask_test_failure_or_skip_remaining_cleanup(self):
        state, process = self.launch("both", "fail-both")
        output = self.check_result(state, process, 31, cluster_removed=False, network_removed=False)
        self.assertIn("fixture result: fail", output)
        self.assertIn("could not terminate K3s node", output)
        self.assertIn("could not remove owned bridge", output)
        self.assertTrue((state / "network-delete-attempted").exists())

    def test_cleanup_failure_fails_an_otherwise_passing_run(self):
        state, process = self.launch("passing", "fail-delete")
        output = self.check_result(state, process, 1, cluster_removed=False)
        self.assertIn("fixture result: pass", output)
        self.assertIn("could not terminate K3s node", output)

    def test_partial_cluster_create_releases_its_network_and_volume(self):
        state, process = self.launch("partial", "partial-create")
        self.check_result(state, process, 23)
        self.assertTrue((state / "cluster-delete-attempted").exists())
        self.assertTrue((state / "network-delete-attempted").exists())

    def test_existing_cluster_is_not_deleted(self):
        state, process = self.launch("existing", "existing")
        output = self.check_result(state, process, 1)
        self.assertIn("refusing to use existing cluster", output)
        self.assertFalse((state / "cluster-delete-attempted").exists())
        self.assertTrue((state / "foreign-node").exists())

    def test_second_forward_failure_drains_first_forward(self):
        state, process = self.launch("forward", "forward-fails")
        output = self.check_result(state, process, 1)
        self.assertIn("port-forward for opensandbox-server did not bind loopback", output)
        self.assertIn("synthetic port-forward failure", output)
        self.assertFalse((state / "test-ready").exists())

    def test_term_stops_test_and_cleans_up(self):
        state, process = self.launch("term", "signal")
        wait_for(state / "test-ready", process)
        process.terminate()
        output = self.check_result(state, process, 143)
        self.assertIn("OpenSandbox deployment stopped: run=", output)
        self.assertTrue((state / "test-stopped").exists())

    def test_skipped_physical_check_is_not_success(self):
        state, process = self.launch("skipped", "skip")
        output = self.check_result(state, process, 1)
        self.assertIn(f"{CANCEL_CASE} did not pass", output)

    def test_skipped_split_leaf_is_not_hidden_by_passing_waitpoint_parent(self):
        state, process = self.launch("skip-split", "skip-split")
        output = self.check_result(state, process, 1)
        self.assertIn(f"fixture result: pass {WAITPOINT_CASE}\n", output)
        self.assertIn(f"{SPLIT_CASE} did not pass", output)

    def test_absent_split_leaf_is_not_hidden_by_passing_waitpoint_parent(self):
        state, process = self.launch("absent-split", "absent-split")
        output = self.check_result(state, process, 1)
        self.assertIn(f"fixture result: pass {WAITPOINT_CASE}\n", output)
        self.assertIn(f"{SPLIT_CASE} did not pass", output)

    def test_guest_build_failure_releases_started_fixture_and_owned_image(self):
        state, process = self.launch("build", "build-fails")
        self.check_result(state, process, 46)
        self.assertTrue((state / "cluster-delete-attempted").exists())
        self.assertTrue((state / "network-delete-attempted").exists())

    def test_existing_guest_image_is_not_deleted(self):
        state, process = self.launch("existing-image", "existing-image")
        output = self.check_result(state, process, 1, image_removed=False)
        self.assertIn("refusing to replace existing guest tag", output)

    def test_successful_import_without_guest_image_in_cri_fails_before_scenarios(self):
        state, process = self.launch("missing-cri-image", "missing-cri-image")
        output = self.check_result(state, process, 48)
        self.assertIn("through CRI after import", output)
        self.assertTrue((state / "guest-imported").exists())
        self.assertFalse((state / "node-archive").exists())
        self.assertFalse((state / "ingress-available").exists())
        self.assertFalse((state / "test-ready").exists())

    def test_guest_import_waits_for_delayed_cri_visibility(self):
        state, process = self.launch("delayed-cri-image", "delayed-cri-image")
        self.check_result(state, process, 0)
        self.assertTrue((state / "guest-delayed").exists())
        self.assertTrue((state / "test-ready").exists())


if __name__ == "__main__":
    tool = Path(sys.argv[0]).name
    if tool == "test_opensandbox_harness.py":
        unittest.main()
    elif tool == "opensandbox-owner":
        sys.exit(owner(sys.argv[1:]))
    else:
        sys.exit(stub(tool, sys.argv[1:]))
