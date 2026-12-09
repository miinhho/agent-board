#!/usr/bin/env python3
"""Exercise the shell harness with synthetic tools and real loopback listeners."""

import http.server
import json
import os
from pathlib import Path
import shutil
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
CONTROL_IP = "127.0.0.2"
SERVER = "opensandbox-server"
INGRESS = "opensandbox-ingress-gateway"


def stub(tool, args):
    state = Path(os.environ["FIXTURE_STATE"])
    mode = os.environ["FIXTURE_MODE"]
    kubeconfig = Path(os.environ["KUBECONFIG"])
    cluster = state / "cluster"
    network = state / "network"
    volume = state / "volume"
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
        assert kubeconfig.read_text() == os.environ["FIXTURE_API_URL"], "Kubernetes API URL points to the wrong run"

    def guest_tag():
        return f"agent-board-opensandbox-waitpoint:{(state / 'cluster-name').read_text()}"

    def server_node():
        return f"k3d-{cluster.read_text()}-server-0"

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
        case "docker", ["ps", "-aq", "--filter", label]:
            assert label.startswith("label=k3d.cluster=ab-open-")
            (state / "cluster-name").write_text(label.rsplit("=", 1)[1])
            if mode == "existing":
                print("pre-existing")
        case "docker", ["network", "create", "--label", label, name]:
            assert name == "k3d-" + (state / "cluster-name").read_text()
            network.write_text(f"{name}\n{label}")
        case "docker", ["network", "inspect", "--format", _, name]:
            assert name == network.read_text().splitlines()[0]
            print(CONTROL_IP)
        case "docker", ["network", "ls", "-q", "--filter", name, "--filter", label]:
            expected_name, expected_label = network.read_text().splitlines()
            assert name == f"name=^{expected_name}$" and label == f"label={expected_label}"
            print(state.name)
        case "docker", ["network", "rm", network_id]:
            assert network_id == state.name
            (state / "network-delete-attempted").touch()
            if mode == "fail-both":
                return 43
            network.unlink()
        case "docker", ["volume", "ls", "-q", "--filter", name, "--filter", label]:
            owner = (state / "cluster-name").read_text()
            assert name == f"name=^k3d-{owner}-images$" and label == f"label=k3d.cluster={owner}"
            if volume.exists():
                print(volume.read_text())
        case "docker", ["volume", "rm", name]:
            assert name == volume.read_text()
            volume.unlink()
        case "docker", ["port", node, "6443/tcp"]:
            assert node == server_node()
            print(os.environ["FIXTURE_API_URL"].removeprefix("https://"))
        case "docker", ["exec", node, "crictl", "pull", _]:
            assert node == server_node()
        case "docker", ["buildx", "build", "--load", "--platform", "linux/amd64", "--build-arg", base, "--label", label, "--tag", tag, directory]:
            assert base == "BASE_IMAGE=" + os.environ["AGENT_BOARD_TEST_CANCEL_IMAGE"]
            assert label == f"agent-board.opensandbox-test={(state / 'cluster-name').read_text()}"
            assert tag == guest_tag()
            assert not cluster.exists(), "guest preparation should not create a cluster"
            build_context = Path(directory)
            assert {item.name for item in build_context.iterdir()} == {
                "Dockerfile", "control-ca.pem", "execution.binpb", "grpcurl", "waitpoint.sh"
            }, "guest Docker build context contains credentials or missing inputs"
            assert (build_context / "control-ca.pem").read_bytes() == Path(os.environ["AGENT_BOARD_TEST_CONTROL_CA"]).read_bytes()
            image.write_text(tag)
            if mode == "build-fails":
                return 46
        case "docker", ["image", "ls", "-q", "--filter", reference, *filters]:
            assert reference == f"reference={guest_tag()}"
            if filters:
                assert filters == ["--filter", f"label=agent-board.opensandbox-test={(state / 'cluster-name').read_text()}"]
            elif mode == "existing-image":
                image.write_text(guest_tag())
            if image.exists():
                print("synthetic-image-id")
        case "docker", ["image", "rm", tag]:
            assert tag == guest_tag() == image.read_text()
            image.unlink()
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
        case "k3d", ["cluster", "create", name, *flags]:
            assert flags[flags.index("--api-port") + 1] == "127.0.0.1:0"
            assert flags[flags.index("--network") + 1] == network.read_text().splitlines()[0]
            volume.write_text(f"k3d-{name}-images")
            if mode == "partial-create":
                return 23
            cluster.write_text(name)
        case "k3d", ["cluster", "delete", name]:
            assert name == (state / "cluster-name").read_text()
            assert os.environ["XDG_CONFIG_HOME"] == str(kubeconfig.parent)
            (state / "cluster-delete-attempted").touch()
            if mode in {"fail-both", "fail-delete"}:
                return 42
            cluster.unlink(missing_ok=True)
            node_archive.unlink(missing_ok=True)
            if mode != "partial-create":
                volume.unlink()
        case "k3d", ["kubeconfig", "get", name]:
            assert name == cluster.read_text()
            print("https://127.0.0.1:0")
        case "kubectl", ["config", "set-cluster", name, server]:
            assert name == f"k3d-{cluster.read_text()}"
            kubeconfig.write_text(server.removeprefix("--server="))
            connected()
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
                assert sys.stdin.read() == os.environ["AGENT_BOARD_TEST_OPENSANDBOX_KEY"]
        case "helm", ["-n", _, "install", "server", *flags]:
            connected()
            host, = [arg.split("=", 1)[1] for arg in flags if arg.startswith("server.gateway.host=")]
            assert host == (state / INGRESS).read_text()
            assert fetch(f"http://{host}/status.ok") == identity(INGRESS)
            (state / "ingress-advertised").write_text(host)
        case "helm", _:
            connected()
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
            assert os.access(os.environ["AGENT_BOARD_TEST_BINARY"], os.X_OK)
            assert os.environ["AGENT_BOARD_TEST_CONTROL_HOST"] == os.environ["AGENT_BOARD_TEST_CONTROL_BIND_HOST"] == CONTROL_IP
            assert len(os.environ["AGENT_BOARD_TEST_PROGRAM_TOKEN"]) == 64
            assert os.environ["AGENT_BOARD_TEST_PROGRAM_TOKEN"] != os.environ["AGENT_BOARD_TEST_OPENSANDBOX_KEY"]
            verify_tls("CONTROL", CONTROL_IP)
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
            if mode == "concurrent":
                wait_for(state / "release")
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
        api = self.enterContext(socket.socket())
        api.bind(("127.0.0.1", 0))
        api.listen()
        api_port = api.getsockname()[1]
        process = subprocess.Popen(
            ["bash", Path(__file__).resolve().with_name("test-opensandbox.sh"), self.root / "charts"],
            cwd=Path(__file__).resolve().parents[1],
            env={**os.environ, "FIXTURE_STATE": str(state), "FIXTURE_MODE": mode, "TMPDIR": str(scratch),
                 "PATH": f"{self.bin}:{os.environ['PATH']}", "FIXTURE_API_URL": f"https://127.0.0.1:{api_port}"},
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, start_new_session=True,
        )
        self.addCleanup(self.stop, process)
        return state, process, api_port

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
        for service in (SERVER, INGRESS):
            endpoint = state / service
            if endpoint.exists():
                host, port = endpoint.read_text().split(":")
                with self.assertRaises(ConnectionRefusedError), socket.create_connection((host, int(port)), timeout=1):
                    self.fail(f"{service} forward survived cleanup")
        return output

    def test_concurrent_runs_have_distinct_live_endpoints(self):
        runs = [self.launch(name, "concurrent") for name in ("one", "two")]
        endpoints, clusters = set(), set()
        for state, process, api_port in runs:
            wait_for(state / "test-ready", process)
            endpoints.add(api_port)
            endpoints.update(int((state / service).read_text().split(":")[1]) for service in (INGRESS, SERVER))
            clusters.add((state / "cluster").read_text())
        self.assertEqual(len(endpoints), 6)
        self.assertEqual(len(clusters), 2)
        for state, _, _ in runs:
            (state / "release").touch()
        for state, process, _ in runs:
            self.assertIn("fixture result: pass", self.check_result(state, process, 0))

    def test_cleanup_failures_do_not_mask_test_failure_or_skip_remaining_cleanup(self):
        state, process, _ = self.launch("both", "fail-both")
        output = self.check_result(state, process, 31, cluster_removed=False, network_removed=False)
        self.assertIn("fixture result: fail", output)
        self.assertRegex(output, r"could not delete k3d cluster .+ \(exit 42\)")
        self.assertRegex(output, r"could not remove network .+ \(exit 43\)")
        self.assertTrue((state / "network-delete-attempted").exists())

    def test_cleanup_failure_fails_an_otherwise_passing_run(self):
        state, process, _ = self.launch("passing", "fail-delete")
        output = self.check_result(state, process, 42, cluster_removed=False)
        self.assertIn("fixture result: pass", output)
        self.assertIn("could not delete k3d cluster", output)

    def test_partial_cluster_create_releases_its_network_and_volume(self):
        state, process, _ = self.launch("partial", "partial-create")
        self.check_result(state, process, 23)
        self.assertTrue((state / "cluster-delete-attempted").exists())
        self.assertTrue((state / "network-delete-attempted").exists())

    def test_existing_cluster_is_not_deleted(self):
        state, process, _ = self.launch("existing", "existing")
        output = self.check_result(state, process, 1)
        self.assertIn("refusing to use existing cluster", output)
        self.assertFalse((state / "cluster-delete-attempted").exists())

    def test_second_forward_failure_drains_first_forward(self):
        state, process, _ = self.launch("forward", "forward-fails")
        output = self.check_result(state, process, 1)
        self.assertIn("port-forward for opensandbox-server did not bind loopback", output)
        self.assertIn("synthetic port-forward failure", output)
        self.assertFalse((state / "test-ready").exists())

    def test_term_stops_test_and_cleans_up(self):
        state, process, _ = self.launch("term", "signal")
        wait_for(state / "test-ready", process)
        process.terminate()
        self.check_result(state, process, 143)
        self.assertTrue((state / "test-stopped").exists())

    def test_skipped_physical_check_is_not_success(self):
        state, process, _ = self.launch("skipped", "skip")
        output = self.check_result(state, process, 1)
        self.assertIn(f"{CANCEL_CASE} did not pass", output)

    def test_skipped_split_leaf_is_not_hidden_by_passing_waitpoint_parent(self):
        state, process, _ = self.launch("skip-split", "skip-split")
        output = self.check_result(state, process, 1)
        self.assertIn(f"fixture result: pass {WAITPOINT_CASE}\n", output)
        self.assertIn(f"{SPLIT_CASE} did not pass", output)

    def test_absent_split_leaf_is_not_hidden_by_passing_waitpoint_parent(self):
        state, process, _ = self.launch("absent-split", "absent-split")
        output = self.check_result(state, process, 1)
        self.assertIn(f"fixture result: pass {WAITPOINT_CASE}\n", output)
        self.assertIn(f"{SPLIT_CASE} did not pass", output)

    def test_guest_build_failure_cleans_image_and_network_without_starting_cluster(self):
        state, process, _ = self.launch("build", "build-fails")
        self.check_result(state, process, 46)
        self.assertFalse((state / "cluster-delete-attempted").exists())
        self.assertTrue((state / "network-delete-attempted").exists())

    def test_existing_guest_image_is_not_deleted(self):
        state, process, _ = self.launch("existing-image", "existing-image")
        output = self.check_result(state, process, 1, image_removed=False)
        self.assertIn("refusing to replace existing guest tag", output)

    def test_successful_import_without_guest_image_in_cri_fails_before_scenarios(self):
        state, process, _ = self.launch("missing-cri-image", "missing-cri-image")
        output = self.check_result(state, process, 48)
        self.assertIn("through CRI after import", output)
        self.assertTrue((state / "guest-imported").exists())
        self.assertFalse((state / "node-archive").exists())
        self.assertFalse((state / "ingress-available").exists())
        self.assertFalse((state / "test-ready").exists())

    def test_guest_import_waits_for_delayed_cri_visibility(self):
        state, process, _ = self.launch("delayed-cri-image", "delayed-cri-image")
        self.check_result(state, process, 0)
        self.assertTrue((state / "guest-delayed").exists())
        self.assertTrue((state / "test-ready").exists())


if __name__ == "__main__":
    tool = Path(sys.argv[0]).name
    if tool == "test_opensandbox_harness.py":
        unittest.main()
    else:
        sys.exit(stub(tool, sys.argv[1:]))
