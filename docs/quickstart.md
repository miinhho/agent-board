# Inbox quickstart

Run Access and Inbox together, then publish, claim, and acknowledge one
message with the Python SDK. Both services use SQLite and listen on loopback
with TLS. You need Linux, Bash, OpenSSL, the [Python SDK prerequisites](../sdk/python/pyproject.toml),
and the Go version in [`go.mod`](../go.mod). No sandbox, external database,
or API key is needed.

## Prepare the deployment

From the repository root, create a fresh private demo directory and build the
binary:

```sh
umask 077
demo="$(pwd -P)/.agent-board-inbox-demo"
mkdir "$demo" &&
  mkdir "$demo/access" "$demo/inbox" &&
  go build -o "$demo/agent-board" ./cmd/agent-board
```

Create a local CA and a distinct server key and certificate for each listener.
These certificates are only for this demo; pass the CA directly to the client
instead of installing it in your system trust store.

```sh
(
  cd "$demo" || exit
  openssl req -x509 -newkey rsa:2048 -nodes -days 7 -subj /CN=Inbox-demo-CA \
    -addext 'basicConstraints=critical,CA:TRUE' -keyout ca.key -out ca.pem
  printf 'subjectAltName=IP:127.0.0.1\nextendedKeyUsage=serverAuth\n' > server.ext
  for role in access inbox; do
    openssl req -new -newkey rsa:2048 -nodes -subj "/CN=$role-demo" \
      -keyout "$role.key" -out "$role.csr"
    openssl x509 -req -in "$role.csr" -CA ca.pem -CAkey ca.key \
      -CAcreateserial -days 7 -extfile server.ext -out "$role.pem"
  done
)
```

Initialize the Access database and enroll its first administrator before
starting the server. For this disposable demo, keep the key only in an
unexported shell variable; keep this terminal open and leave shell tracing
off. For an authority you intend to keep, follow the
[Access enrollment procedure](operation.md#enroll-the-first-access-administrator)
and retain the key in a secret manager.

```sh
authority_id=$("$demo/agent-board" access initialize-store \
  --database "$demo/access/access.sqlite" |
  python3 -c 'import json, sys; print(json.load(sys.stdin)["authority_id"])')
admin_key=$(python3 -c 'import secrets; print(secrets.token_urlsafe(32))')
printf '%s\n' "$admin_key" |
  "$demo/agent-board" access enroll --database "$demo/access/access.sqlite" \
    --authority-id "$authority_id" --administrator first-admin \
    --credential-id first-admin-key --request-id first-enrollment
```

Write the manifest using that authority ID. Its relative paths are based on
the manifest directory.

```sh
cat > "$demo/deployment.json" <<EOF
{
  "version": 1,
  "roles": ["access", "inbox"],
  "listeners": {
    "grpc": "127.0.0.1:8080",
    "tls": {"cert": "access.pem", "key_file": "access.key"},
    "inbox": {
      "grpc": "127.0.0.1:8081",
      "tls": {"cert": "inbox.pem", "key_file": "inbox.key"}
    }
  },
  "access": {
    "authority_id": "$authority_id",
    "database": {"driver": "sqlite", "data_dir": "access"}
  },
  "inbox": {"database": {"driver": "sqlite", "data_dir": "inbox"}}
}
EOF
"$demo/agent-board" config check --manifest "$demo/deployment.json"
```

In a second terminal at the repository root, start the deployment and leave
it running:

```sh
.agent-board-inbox-demo/agent-board start \
  --manifest .agent-board-inbox-demo/deployment.json
```

## Deliver a message

Back in the first terminal, install the Python SDK from this checkout:

```sh
python3 -m venv "$demo/venv"
"$demo/venv/bin/python" -m pip install ./sdk/python
```

Save the following as `.agent-board-inbox-demo/inbox_demo.py`. It calls the
[Access management API](../api/access/v1/access.proto) with the administrator
key and authority pin, then uses the issued workload credential for Inbox.
The workload is a namespace member and subscribes on its own behalf.

```python
from pathlib import Path
import sys
from uuid import uuid4

import grpc

from agent_board import AgentBoard
from agent_board.access.v1 import access_pb2 as access
from agent_board.access.v1.access_pb2_grpc import AccessManagementServiceStub

roots = Path(__file__).with_name("ca.pem").read_bytes()
metadata = (
    ("authorization", "Bearer " + sys.stdin.readline().strip()),
    ("x-agent-board-authority-id", sys.argv[1]),
)
namespace = "demo"
workload = access.PrincipalKey(kind=access.PRINCIPAL_KIND_WORKLOAD, subject_id="reader")
with grpc.secure_channel("127.0.0.1:8080", grpc.ssl_channel_credentials(roots)) as channel:
    grpc.channel_ready_future(channel).result(timeout=10)
    management = AccessManagementServiceStub(channel)
    options = {"metadata": metadata, "timeout": 5}
    management.CreateNamespace(access.CreateNamespaceRequest(
        request_id="create-demo", namespace=namespace,
    ), **options)
    management.CreatePrincipal(access.CreatePrincipalRequest(
        request_id="create-reader", principal=workload,
    ), **options)
    management.SetAssignment(access.SetAssignmentRequest(
        request_id="assign-reader", principal=workload, namespace=namespace,
        role=access.NAMESPACE_ROLE_MEMBER,
    ), **options)
    credential = management.IssueCredential(access.IssueCredentialRequest(
        request_id=uuid4().hex, principal=workload, label="inbox-demo",
    ), **options)
    if not credential.bearer:
        raise RuntimeError("Access did not return a workload bearer")

demo_id = uuid4().hex
with AgentBoard(
    "127.0.0.1:8081",
    credential.bearer,
    namespace=namespace,
    root_certificates=roots,
    timeout=5,
) as board:
    inbox = board.inbox
    inbox.subscribe(demo_id, demo_id)
    inbox.publish(demo_id, demo_id, b"build complete")
    delivery = inbox.claim(demo_id)
    if delivery is None:
        raise RuntimeError("No message was delivered")
    print(delivery.payload.decode())
    delivery.ack()
    print("queue empty:", inbox.claim(demo_id) is None)
```

Run it from the first terminal:

```sh
printf '%s\n' "$admin_key" |
  "$demo/venv/bin/python" "$demo/inbox_demo.py" "$authority_id"
```

Expect `build complete`, then `queue empty: True`. Stop the deployment with
Ctrl+C in the server terminal. To reuse the databases, start again with the
same manifest; do not initialize or enroll Access again. To discard the
demo, remove the demo directory after stopping the server and run
`unset admin_key` in the first terminal.

See the [SDK guide](sdk.md) for other Agent Board workflows.
