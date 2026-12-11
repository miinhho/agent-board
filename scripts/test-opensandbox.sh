#!/usr/bin/env bash
# Run from the repo root on a disposable Linux/amd64 host with local Docker.
set -euo pipefail
umask 077
if [[ ${1:-} != --deploy ]]; then
  command -v socat >/dev/null || { printf 'OpenSandbox: socat is required for test TLS forwards\n' >&2; exit 1; }
  charts=$(realpath "${1:?path to manifests/charts}")
  scratch=$(mktemp -d)
  compiler=
  cleanup_bootstrap() {
    local status=$?
    trap '' HUP INT TERM
    if [[ -n "$compiler" ]]; then
      kill "$compiler" 2>/dev/null || true
      wait "$compiler" 2>/dev/null || true
    fi
    rm -rf -- "$scratch"
    exit "$status"
  }
  trap cleanup_bootstrap EXIT
  trap 'exit 129' HUP
  trap 'exit 130' INT
  trap 'exit 143' TERM
  TMPDIR="$scratch" timeout -k 5s 0 go build -o "$scratch/opensandbox-owner" ./internal/testharness/opensandbox &
  compiler=$!
  wait "$compiler"
  compiler=
  # Replace the wrapper so TERM reaches the run owner, not a go run shim.
  exec "$scratch/opensandbox-owner" "$scratch" "${BASH_SOURCE[0]}" "$charts"
fi

charts=${2:?}
scratch=${OPEN_SANDBOX_SCRATCH:?}
run=${OPEN_SANDBOX_RUN:?}
server_node=${OPEN_SANDBOX_NODE_ID:?}
guest_image=${OPEN_SANDBOX_GUEST:?}
control_address=${OPEN_SANDBOX_CONTROL:?}
fixtures=internal/app/testdata/opensandbox
resource_label=agent-board.opensandbox-test
export PATH="$scratch:$PATH" KUBECONFIG="$scratch/kubeconfig" TMPDIR="$scratch"
forwards=()
active=

cleanup_failed() {
  local status=$1
  shift
  printf 'OpenSandbox cleanup: %s (exit %s)\n' "$*" "$status" >&2
  if (( result == 0 )); then result=$status; fi
}

stop_child() {
  local pid=$1
  if kill -0 "$pid" 2>/dev/null; then
    kill "$pid" 2>/dev/null || {
      if kill -0 "$pid" 2>/dev/null; then cleanup_failed 1 "could not stop child $pid"; fi
    }
  fi
  # A terminated child is expected to exit nonzero.
  wait "$pid" 2>/dev/null || true
  # A driver such as go test can exit before its own children handle TERM.
  # Its timeout wrapper assigned a private process group; finish that group.
  if kill -0 -- "-$pid" 2>/dev/null; then
    kill -KILL -- "-$pid" 2>/dev/null || {
      if kill -0 -- "-$pid" 2>/dev/null; then cleanup_failed 1 "could not stop process group $pid"; fi
    }
  fi
}

cleanup() {
  local result=$?
  trap '' HUP INT TERM
  if [[ -n "$active" ]]; then stop_child "$active"; fi
  local pid
  for pid in "${forwards[@]}"; do stop_child "$pid"; done
  # Include a child launched just before a signal interrupted recording $!.
  local -a children
  mapfile -t children < <(jobs -pr)
  for pid in "${children[@]}"; do stop_child "$pid"; done
  exit "$result"
}
trap cleanup EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

# Wait as a shell builtin so the signal traps can stop the active process tree
# (GNU timeout forwards TERM to its process group; 0 adds no runtime limit).
run_interruptibly() {
  timeout -k 5s 0 "$@" &
  active=$!
  local status=0
  wait "$active" || status=$?
  active=
  return "$status"
}

# An ephemeral local port is allocated by kubectl's listener, not by probing
# and releasing a port before binding. Keep the same forward for the whole test.
start_forward() {
  local service=$1 log="$scratch/forward-$1" line n pid
  : > "$log"
  timeout -k 5s 0 kubectl -n "$ns" port-forward --address 127.0.0.1 "svc/$service" :80 >> "$log" 2>&1 &
  pid=$!
  forwards+=("$pid")
  for ((n=0; n<100; n++)); do
    while IFS= read -r line; do
      if [[ "$line" =~ ^Forwarding\ from\ (127\.0\.0\.1:[1-9][0-9]{0,4})\ -\>\ [0-9]+$ ]]; then
        forward_address=${BASH_REMATCH[1]}
        printf '%s\n' "$forward_address" >> "$scratch/forward-addresses"
        return 0
      fi
    done < "$log"
    kill -0 "$pid" 2>/dev/null || break
    sleep 0.1
  done
  printf 'OpenSandbox: port-forward for %s did not bind loopback\n' "$service" >&2
  cat "$log" >&2
  return 1
}

# TLS terminates only on the disposable host. The other end remains the real
# Kubernetes port-forward; bytes (including execd event streams) pass unchanged.
start_tls_forward() {
  local name=$1 upstream=$2 log="$scratch/tls-$1.log" line n pid
  : > "$log"
  timeout -k 5s 0 socat -d -d \
    "OPENSSL-LISTEN:0,bind=127.0.0.1,reuseaddr,fork,verify=0,cert=$scratch/provider/server.pem,key=$scratch/provider/server.key" \
    "TCP4:$upstream" >> "$log" 2>&1 &
  pid=$!
  forwards+=("$pid")
  for ((n=0; n<100; n++)); do
    while IFS= read -r line; do
      if [[ "$line" =~ listening\ on\ AF=2\ (127\.0\.0\.1:[1-9][0-9]{0,4})$ ]]; then
        forward_address=${BASH_REMATCH[1]}
        printf '%s\n' "$forward_address" >> "$scratch/forward-addresses"
        return 0
      fi
    done < "$log"
    kill -0 "$pid" 2>/dev/null || break
    sleep 0.1
  done
  printf 'OpenSandbox: TLS forward for %s did not bind loopback\n' "$name" >&2
  cat "$log" >&2
  return 1
}

wait_for_deployment() {
  local status=0
  run_interruptibly kubectl -n "$ns" wait --for=condition=Available deployment "$@" --timeout=150s ||
    status=$?
  if (( status != 0 )); then
    run_interruptibly kubectl -n "$ns" --request-timeout=5s get pods,events >&2 || true
  fi
  return "$status"
}

fetch() {
  run_interruptibly timeout --foreground -k 1s 90s curl -fsSL --retry 3 -o "$scratch/$1" "$2"
  (cd "$scratch" && echo "$3  $1" | sha256sum -c -)
}
fetch kubectl https://dl.k8s.io/release/v1.34.3/bin/linux/amd64/kubectl ab60ca5f0fd60c1eb81b52909e67060e3ba0bd27e55a8ac147cbc2172ff14212
fetch helm.tgz https://get.helm.sh/helm-v3.19.4-linux-amd64.tar.gz 759c656fbd9c11e6a47784ecbeac6ad1eb16a9e76d202e51163ab78504848862
tar xzf "$scratch/helm.tgz" -C "$scratch" --strip-components=1 linux-amd64/helm
chmod +x "$scratch/kubectl"

# The module waits for a log message; confirm readiness through the real
# published API using the private kubeconfig's CA and client credentials.
for attempt in {1..12}; do
  if run_interruptibly kubectl --request-timeout=5s get --raw=/readyz > /dev/null; then
    break
  fi
  if (( attempt == 12 )); then exit 1; fi
  sleep 0.5
done

certificates() {
  local purpose=$1 address=$2 dir="$scratch/$1"
  mkdir "$dir"
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 1 -sha256 \
    -subj "/CN=OpenSandbox test $purpose CA" -addext 'basicConstraints=critical,CA:TRUE' \
    -addext 'keyUsage=critical,keyCertSign' -keyout "$dir/ca.key" -out "$dir/ca.pem"
  openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
    -subj "/CN=OpenSandbox test $purpose" -keyout "$dir/server.key" -out "$dir/server.csr"
  printf 'basicConstraints=critical,CA:FALSE\nextendedKeyUsage=serverAuth\nsubjectAltName=IP:%s\n' "$address" > "$dir/server.ext"
  openssl x509 -req -days 1 -sha256 -in "$dir/server.csr" -CA "$dir/ca.pem" -CAkey "$dir/ca.key" \
    -CAcreateserial -extfile "$dir/server.ext" -out "$dir/server.pem"
}

build_guest() {
  local context="$scratch/guest"
  mkdir "$context"
  cp "$fixtures"/{Dockerfile,waitpoint.sh} "$context"
  cp "$AGENT_BOARD_TEST_CONTROL_CA" "$context/control-ca.pem"
  run_interruptibly go run "$fixtures/descriptor.go" > "$context/execution.binpb"
  run_interruptibly env GOBIN="$context" GOOS=linux GOARCH=amd64 CGO_ENABLED=0 \
    go install github.com/fullstorydev/grpcurl/cmd/grpcurl@v1.9.3
  run_interruptibly docker buildx build --load --platform linux/amd64 --build-arg "BASE_IMAGE=$AGENT_BOARD_TEST_CANCEL_IMAGE" \
    --label "$resource_label=$run" --tag "$guest_image" "$context"
}

export AGENT_BOARD_TEST_CONTROL_HOST="$control_address" AGENT_BOARD_TEST_CONTROL_BIND_HOST="$control_address"
certificates control "$control_address"
certificates provider 127.0.0.1
export AGENT_BOARD_TEST_CONTROL_CA="$scratch/control/ca.pem" AGENT_BOARD_TEST_CONTROL_CERT="$scratch/control/server.pem" \
  AGENT_BOARD_TEST_CONTROL_KEY="$scratch/control/server.key"
export AGENT_BOARD_TEST_OPENSANDBOX_CA="$scratch/provider/ca.pem" AGENT_BOARD_TEST_OPENSANDBOX_EXECD_CA="$scratch/provider/ca.pem"
export AGENT_BOARD_TEST_BINARY="$scratch/agent-board"
run_interruptibly go build -o "$AGENT_BOARD_TEST_BINARY" ./cmd/agent-board
export AGENT_BOARD_TEST_CANCEL_IMAGE='docker.io/library/ubuntu:24.04@sha256:168a88cc61bdd95c8f871e3903d4e0a525e340c2b28a70dadd6d1503ecc7c391'
export AGENT_BOARD_TEST_OPENSANDBOX_IMAGE="$AGENT_BOARD_TEST_CANCEL_IMAGE"
export AGENT_BOARD_TEST_WAITPOINT_IMAGE="docker.io/library/$guest_image"
build_guest
# Copy directly to the node that runs the guest, not to a shared importer
# volume whose success would not prove that this node received the archive.
guest_archive="$scratch/waitpoint-image.tar"
node_archive=/tmp/agent-board-waitpoint-image.tar
run_interruptibly docker image save --output "$guest_archive" "$guest_image"
run_interruptibly docker cp "$guest_archive" "$server_node:$node_archive"
run_interruptibly docker exec "$server_node" ctr --namespace k8s.io images import "$node_archive"
run_interruptibly docker exec "$server_node" rm "$node_archive"
rm -- "$guest_archive"
# Containerd's CRI image cache is updated asynchronously after ctr returns.
status=1
for attempt in {1..10}; do
  if run_interruptibly timeout --foreground -k 1s 2s docker exec "$server_node" crictl inspecti "$AGENT_BOARD_TEST_WAITPOINT_IMAGE" > /dev/null 2>&1; then
    status=0
    break
  else
    status=$?
  fi
  sleep 0.2
done
if (( status != 0 )); then
  printf 'OpenSandbox: %s cannot see guest image %s through CRI after import\n' "$server_node" "$AGENT_BOARD_TEST_WAITPOINT_IMAGE" >&2
  exit "$status"
fi
ns=opensandbox-system
run_interruptibly helm install base "$charts/base"
run_interruptibly kubectl create namespace opensandbox
export AGENT_BOARD_TEST_OPENSANDBOX_KEY
AGENT_BOARD_TEST_OPENSANDBOX_KEY=$(openssl rand -hex 32)
printf %s "$AGENT_BOARD_TEST_OPENSANDBOX_KEY" > "$scratch/api-key"
run_interruptibly kubectl -n "$ns" create secret generic opensandbox-api-key --from-file="api-key=$scratch/api-key"
rm -- "$scratch/api-key"

execd='opensandbox/execd:release-1.3.0@sha256:98b148fd299dd1b806692a9fcedc489e6ce1eaf69bf6e55d41b79cf4f6a52167'
cat > "$scratch/server.toml" <<EOF
[server]
host = "0.0.0.0"
port = 80
[runtime]
type = "kubernetes"
execd_image = "$execd"
[kubernetes]
namespace = "opensandbox"
workload_provider = "batchsandbox"
batchsandbox_template_file = "/etc/opensandbox/example.batchsandbox-template.yaml"
image_pull_policy = "IfNotPresent"
[egress]
image = "opensandbox/egress:release-1.3.0@sha256:754647d1dd87a177b53e724bfab15ca1d631251489b44283f3296e5423bcb67d"
mode = "dns"
EOF
run_interruptibly helm -n "$ns" install controller "$charts/controller" --set controller.image.repository=opensandbox/controller \
  --set-string controller.image.tag=release-1.3.0@sha256:753d4a56ea4efe632dcbcc0efc27658ec351014b852a797b16e1e653dd9f9048
run_interruptibly helm -n "$ns" install gateway "$charts/ingress-gateway" --set gateway.image.repository=opensandbox/ingress \
  --set-string gateway.image.tag=release-1.3.0@sha256:0a141106c6b2e47b264d96ff5dd93a9a6bd4a1867f21e92a896e16d235ecb98a \
  --set gateway.replicaCount=1,gateway.resources.requests.memory=128Mi,gateway.resources.limits.memory=512Mi
wait_for_deployment opensandbox-ingress-gateway
start_forward opensandbox-ingress-gateway
start_tls_forward opensandbox-ingress-gateway "$forward_address"
ingress_address=$forward_address
run_interruptibly curl --noproxy '*' --cacert "$AGENT_BOARD_TEST_OPENSANDBOX_EXECD_CA" -fsS --max-time 5 "https://$ingress_address/status.ok" > /dev/null
run_interruptibly helm -n "$ns" install server "$charts/server" --set server.image.repository=opensandbox/server \
  --set-string server.image.tag=release-1.3.0@sha256:7b7b314cc7e5e9c04f315d7b159ea2fd23cf473b09e9a50079991062a422c160 \
  --set server.resources.requests.memory=256Mi,server.resources.limits.memory=1Gi \
  --set server.gateway.enabled=true --set-string "server.gateway.host=$ingress_address" \
  --set-file "configToml=$scratch/server.toml" --set-string 'server.env[0].name=OPENSANDBOX_SERVER_API_KEY' \
  --set-string 'server.env[0].valueFrom.secretKeyRef.name=opensandbox-api-key,server.env[0].valueFrom.secretKeyRef.key=api-key'
for image in "$AGENT_BOARD_TEST_CANCEL_IMAGE" "docker.io/$execd"; do
  run_interruptibly docker exec "$server_node" crictl pull "$image"
done
wait_for_deployment --all
start_forward opensandbox-server
start_tls_forward opensandbox-server "$forward_address"
export AGENT_BOARD_TEST_OPENSANDBOX_URL="https://$forward_address"
run_interruptibly curl --noproxy '*' --cacert "$AGENT_BOARD_TEST_OPENSANDBOX_CA" -fsS --max-time 5 "$AGENT_BOARD_TEST_OPENSANDBOX_URL/health" > /dev/null
lifecycle_case=TestLiveOpenSandboxLifecycle
cancel_case=TestLiveOpenSandboxCancelRunProcess
waitpoint_case=TestLiveOpenSandboxWaitpointAcrossRestart
test_status=0
run_interruptibly env NO_PROXY='*' no_proxy='*' go test -json -count=1 -timeout 5m \
  -run "^(${lifecycle_case}|${cancel_case}|${waitpoint_case})$" ./internal/app/integration > "$scratch/result.jsonl" || test_status=$?
output_status=0
jq -jr 'select(.Output) | .Output' "$scratch/result.jsonl" || output_status=$?
if (( test_status != 0 )); then exit "$test_status"; fi
if (( output_status != 0 )); then exit "$output_status"; fi
# Go can pass the parent when a required subtest is skipped, or report
# success matching nothing. Require one passing terminal event for each leaf.
for name in "$lifecycle_case" "$cancel_case" "$waitpoint_case/split=false" "$waitpoint_case/split=true"; do
  if ! jq -se --arg name "$name" \
    '[.[] | select(.Test == $name and (.Action == "pass" or .Action == "skip" or .Action == "fail")) | .Action] == ["pass"]' \
    "$scratch/result.jsonl" > /dev/null; then
    printf 'OpenSandbox: %s did not pass (skipped or absent)\n' "$name" >&2
    exit 1
  fi
done
