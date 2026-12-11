"""Disposable A2A providers and an exact-path TLS listener switch for the console test."""

from collections import Counter
from contextlib import contextmanager
from http.client import HTTPSConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import ssl
import threading
from urllib.parse import urlsplit


INDEX_PATH = "/__verify/a2a-index"
AGENT_PATH = "/__verify/Agent"
MESSAGE_PATH = "/__verify/agent"
PROVIDERS = ("initial", "replacement", "message")


@contextmanager
def a2a_fixture(tls, ca):
    lock = threading.Lock()
    counts = Counter()
    gateways = {}
    mode = "initial"
    upstream_tls = ssl.create_default_context(cafile=str(ca))
    provider_paths = {f"/provider/{target}": target for target in PROVIDERS}

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def reply(self, status, body, media="application/json"):
            self.send_response(status)
            self.send_header("Content-Type", media)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def reply_json(self, status, body):
            self.reply(status, json.dumps(body).encode())

        def forward(self, body=None):
            with lock:
                active = mode
            if active == "cross":
                active = "replica" if self.command == "POST" else "initial"
            elif active == "cross-read":
                method = json.loads(body).get("request", {}).get("method") if body else None
                active = "replica" if method == "GetTask" else "initial"
            elif active == "malformed-reply":
                active = "initial"
            address = gateways.get(active)
            if not address:
                self.reply_json(503, {"error": "fixture listener unavailable"})
                return
            # Only these preconfigured exact paths and local listeners are proxied.
            headers = {key: self.headers[key] for key in (
                "Authorization", "Content-Type", "A2A-Version", "Cookie",
            ) if key in self.headers}
            conn = HTTPSConnection(address, context=upstream_tls, timeout=5)
            try:
                conn.request(self.command, self.path, body=body, headers=headers)
                res = conn.getresponse()
                self.reply(res.status, res.read(1024 * 1024), res.getheader("Content-Type", "text/plain"))
            finally:
                conn.close()

        def do_GET(self):
            if self.path == "/__verify/a2a-counts":
                with lock:
                    count = dict(counts)
                self.reply_json(200, count)
            elif urlsplit(self.path).path == INDEX_PATH:
                self.forward()
            else:
                self.reply_json(404, {})

        def do_POST(self):
            nonlocal mode
            target = provider_paths.get(self.path)
            if target:
                with lock:
                    counts[f"{target}:request"] += 1
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= 4096:
                self.reply_json(400, {})
                return
            body = self.rfile.read(size)
            if self.path in (AGENT_PATH, MESSAGE_PATH):
                self.forward(body)
                return
            payload = json.loads(body)
            if self.path == "/__verify/a2a-mode" and payload in (
                "initial", "replacement", "cross", "cross-read", "malformed-reply", "unavailable",
            ):
                with lock:
                    mode = payload
                self.reply_json(200, {})
                return
            if not target:
                self.reply_json(404, {})
                return
            method = payload.get("method")
            with lock:
                counts[f"{target}:{method}"] += 1
                malformed_reply = mode == "malformed-reply"
            if (self.headers.get_all("A2A-Version") != ["1.0"] or
                    any(self.headers.get(key) for key in ("Authorization", "Cookie"))):
                self.reply_json(400, {"error": "incorrect upstream version or forwarded credentials"})
                return
            reply = {"jsonrpc": "2.0", "id": payload["id"]}
            if method == "SendMessage":
                params = payload.get("params", {})
                message = params.get("message", {})
                if (message.get("parts") != [{"text": "Agent Board route verification"}] or
                        message.get("role") != "ROLE_USER" or message.get("taskId") or
                        not params.get("configuration", {}).get("returnImmediately")):
                    self.reply_json(400, {"error": "not the fixed disposable probe"})
                    return
                if target == "message":
                    result = {"message": {"messageId": "message-fixture", "contextId": "message-thread", "role": "ROLE_AGENT",
                                          "parts": [{"text": "Separate exact-path fixture"}]}}
                    if malformed_reply:
                        reply["id"] += "-uncorrelated"
                else:
                    state = "WORKING" if target == "initial" else "REJECTED"
                    result = {"task": {"id": f"{target}-private-task", "contextId": target,
                                       "status": {"state": f"TASK_STATE_{state}"}}}
                self.reply_json(200, {**reply, "result": result})
            elif method == "GetTask" and target == "initial" and payload.get("params", {}).get("id") == "initial-private-task":
                self.reply_json(200, {**reply, "error": {"code": -32001, "message": "fixture read rejected"}})
            else:
                self.reply_json(400, {"error": "unexpected fixture method or task handle"})

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(tls["cert"], tls["key"])
        server.socket = context.wrap_socket(server.socket, server_side=True)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield f"https://127.0.0.1:{server.server_port}", gateways
        finally:
            server.shutdown()
            thread.join()


def operator_config(origin, namespace, target):
    return {
        "a2a_paths": {
            AGENT_PATH: {"namespace": namespace, "capability_id": "console-a2a"},
            MESSAGE_PATH: {"namespace": namespace, "capability_id": "console-a2a-message"},
            "/__verify/unresolved": {"namespace": namespace, "capability_id": "unregistered-a2a"},
            "/__verify/grants-route": {
                "namespace": namespace,
                "capability_id": "console-a2a-message" if target == "replacement" else "console-a2a",
            },
        },
        "a2a_operator": {"index_path": INDEX_PATH, "fixtures": {
            AGENT_PATH: {"upstream_id": f"fixture-{target}", "endpoint": f"{origin}/provider/{target}"},
            MESSAGE_PATH: {"upstream_id": "fixture-message", "endpoint": f"{origin}/provider/message"},
        }},
    }
