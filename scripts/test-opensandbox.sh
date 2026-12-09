#!/usr/bin/env bash
# Run from the repo root on a disposable Linux/amd64 host with local Docker.
set -euo pipefail
umask 077
charts=$(realpath "${1:?path to manifests/charts}")
fixtures=internal/app/testdata/opensandbox
scratch=$(mktemp -d)
export PATH="$scratch:$PATH" KUBECONFIG="$scratch/kubeconfig" TMPDIR="$scratch"
forwards=()
network_name=
resource_label=agent-board.opensandbox-test
guest_image=
create_attempted=false
active=

cleanup_failed() {
  local status=$1
  shift
  printf 'OpenSandbox cleanup: %s (exit %s)\n' "$*" "$status" >&2
  if (( result == 0 )); then result=$status; fi
}

# k3d may not know about the image volume if creation stopped before it
# recorded any nodes. Match both the expected name and its ownership label.
remove_owned() {
  local kind=$1 name=$2 label=$3 resource
  if resource=$(timeout -k 5s 10s docker "$kind" ls -q --filter "name=^${name}$" --filter "label=$label"); then
    if [[ -n "$resource" ]]; then
      timeout -k 5s 20s docker "$kind" rm "$resource" ||
        cleanup_failed "$?" "could not remove $kind $name"
    fi
  else
    cleanup_failed "$?" "could not find owned $kind $name"
  fi
}

stop_child() {
  local pid=$1
  if kill -0 "$pid" 2>/dev/null; then
    kill "$pid" || { cleanup_failed "$?" "could not stop child $pid"; return; }
  fi
  # A terminated child is expected to exit nonzero.
  wait "$pid" 2>/dev/null || true
}

cleanup() {
  local result=$?
  trap '' HUP INT TERM
  if [[ -n "$active" ]]; then stop_child "$active"; fi
  local pid
  for pid in "${forwards[@]}"; do stop_child "$pid"; done
  if "$create_attempted"; then
    XDG_CONFIG_HOME="$scratch" timeout -k 5s 20s k3d cluster delete "$cluster" ||
      cleanup_failed "$?" "could not delete k3d cluster $cluster"
    remove_owned volume "k3d-$cluster-images" "k3d.cluster=$cluster"
  fi
  if [[ -n "$network_name" ]]; then
    remove_owned network "$network_name" "$resource_label=$cluster"
  fi
  if [[ -n "$guest_image" ]]; then
    local tagged
    if tagged=$(timeout -k 5s 10s docker image ls -q --filter "reference=$guest_image" --filter "label=$resource_label=$cluster"); then
      if [[ -n "$tagged" ]]; then
        timeout -k 5s 20s docker image rm "$guest_image" ||
          cleanup_failed "$?" "could not remove guest image $guest_image"
      fi
    else
      cleanup_failed "$?" "could not find owned guest image $guest_image"
    fi
  fi
  rm -rf -- "$scratch" || cleanup_failed "$?" "could not remove scratch directory $scratch"
  exit "$result"
}
trap cleanup EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM
cluster="ab-open-$(openssl rand -hex 12)"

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
  kubectl -n "$ns" port-forward --address 127.0.0.1 "svc/$service" :80 >> "$log" 2>&1 &
  pid=$!
  forwards+=("$pid")
  for ((n=0; n<100; n++)); do
    while IFS= read -r line; do
      if [[ "$line" =~ ^Forwarding\ from\ (127\.0\.0\.1:[1-9][0-9]{0,4})\ -\>\ [0-9]+$ ]]; then
        forward_address=${BASH_REMATCH[1]}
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

wait_for_deployment() {
  local status=0
  run_interruptibly kubectl -n "$ns" wait --for=condition=Available deployment "$@" --timeout=150s ||
    status=$?
  if (( status != 0 )); then
    kubectl -n "$ns" --request-timeout=5s get pods,events >&2 || true
  fi
  return "$status"
}

fetch() {
  curl -fsSL --retry 3 -o "$scratch/$1" "$2"
  (cd "$scratch" && echo "$3  $1" | sha256sum -c -)
}
fetch k3d https://github.com/k3d-io/k3d/releases/download/v5.8.3/k3d-linux-amd64 dbaa79a76ace7f4ca230a1ff41dc7d8a5036a8ad0309e9c54f9bf3836dbe853e
fetch kubectl https://dl.k8s.io/release/v1.34.3/bin/linux/amd64/kubectl ab60ca5f0fd60c1eb81b52909e67060e3ba0bd27e55a8ac147cbc2172ff14212
fetch helm.tgz https://get.helm.sh/helm-v3.19.4-linux-amd64.tar.gz 759c656fbd9c11e6a47784ecbeac6ad1eb16a9e76d202e51163ab78504848862
tar xzf "$scratch/helm.tgz" -C "$scratch" --strip-components=1 linux-amd64/helm
chmod +x "$scratch"/{k3d,kubectl}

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
    --label "$resource_label=$cluster" --tag "$guest_image" "$context"
}

# Use a separately owned network so even a create failure before k3d records
# any nodes cannot strand it. Do not let k3d reuse a pre-existing cluster.
existing=$(docker ps -aq --filter "label=k3d.cluster=$cluster")
if [[ -n "$existing" ]]; then
  printf 'OpenSandbox: refusing to use existing cluster %s\n' "$cluster" >&2
  exit 1
fi
image_tag="agent-board-opensandbox-waitpoint:$cluster"
existing=$(docker image ls -q --filter "reference=$image_tag")
if [[ -n "$existing" ]]; then
  printf 'OpenSandbox: refusing to replace existing guest tag %s\n' "$image_tag" >&2
  exit 1
fi
network_name="k3d-$cluster"
docker network create --label "$resource_label=$cluster" "$network_name" > /dev/null
# k3s pods can reach the host's dedicated Docker bridge address. Do not bind
# the program's TLS listener to a wildcard or rely on host DNS in the pod.
control_address=$(docker network inspect --format '{{(index .IPAM.Config 0).Gateway}}' "$network_name")
if [[ ! "$control_address" =~ ^([0-9]{1,3}\.){3}[0-9]{1,3}$ ]]; then
  printf 'OpenSandbox: expected an IPv4 Docker bridge gateway, got %q\n' "$control_address" >&2
  exit 1
fi
export AGENT_BOARD_TEST_CONTROL_HOST="$control_address" AGENT_BOARD_TEST_CONTROL_BIND_HOST="$control_address"
certificates control "$control_address"
certificates internal 127.0.0.1
export AGENT_BOARD_TEST_CONTROL_CA="$scratch/control/ca.pem" AGENT_BOARD_TEST_CONTROL_CERT="$scratch/control/server.pem" \
  AGENT_BOARD_TEST_CONTROL_KEY="$scratch/control/server.key"
export AGENT_BOARD_TEST_INTERNAL_CA="$scratch/internal/ca.pem" AGENT_BOARD_TEST_INTERNAL_CERT="$scratch/internal/server.pem" \
  AGENT_BOARD_TEST_INTERNAL_KEY="$scratch/internal/server.key"
export AGENT_BOARD_TEST_BINARY="$scratch/agent-board" AGENT_BOARD_TEST_PROGRAM_TOKEN
AGENT_BOARD_TEST_PROGRAM_TOKEN=$(openssl rand -hex 32)
run_interruptibly go build -o "$AGENT_BOARD_TEST_BINARY" ./cmd/agent-board
export AGENT_BOARD_TEST_CANCEL_IMAGE='docker.io/library/ubuntu:24.04@sha256:168a88cc61bdd95c8f871e3903d4e0a525e340c2b28a70dadd6d1503ecc7c391'
guest_image="$image_tag"
export AGENT_BOARD_TEST_WAITPOINT_IMAGE="docker.io/library/$guest_image"
build_guest
create_attempted=true
run_interruptibly k3d cluster create "$cluster" --image rancher/k3s:v1.34.3-k3s1 \
  --servers 1 --agents 0 --no-lb --network "$network_name" \
  --api-port 127.0.0.1:0 --k3s-arg '--disable=traefik,servicelb,metrics-server@server:*' \
  --kubeconfig-update-default=false --kubeconfig-switch-context=false --wait --timeout 2m
server_node="k3d-$cluster-server-0"
# Docker publishes the API port atomically; k3d 5.8.3 writes the requested
# port (0) to its kubeconfig. Change only the URL, retaining k3d's TLS settings.
api_address=$(docker port "$server_node" 6443/tcp)
if [[ ! "$api_address" =~ ^127\.0\.0\.1:[1-9][0-9]{0,4}$ ]]; then
  printf 'OpenSandbox: expected one loopback API address for %s, got %q\n' "$cluster" "$api_address" >&2
  exit 1
fi
k3d kubeconfig get "$cluster" > "$KUBECONFIG"
kubectl config set-cluster "k3d-$cluster" --server="https://$api_address"
# Copy directly to the node that runs the guest. k3d's shared-volume
# importer can return success even when the node cannot see its archive.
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
  if run_interruptibly timeout -k 1s 2s docker exec "$server_node" crictl inspecti "$AGENT_BOARD_TEST_WAITPOINT_IMAGE" > /dev/null 2>&1; then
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
helm install base "$charts/base"
kubectl create namespace opensandbox
export AGENT_BOARD_TEST_OPENSANDBOX_KEY
AGENT_BOARD_TEST_OPENSANDBOX_KEY=$(openssl rand -hex 32)
printf %s "$AGENT_BOARD_TEST_OPENSANDBOX_KEY" | kubectl -n "$ns" create secret generic opensandbox-api-key --from-file=api-key=/dev/stdin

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
helm -n "$ns" install controller "$charts/controller" --set controller.image.repository=opensandbox/controller \
  --set-string controller.image.tag=release-1.3.0@sha256:753d4a56ea4efe632dcbcc0efc27658ec351014b852a797b16e1e653dd9f9048
helm -n "$ns" install gateway "$charts/ingress-gateway" --set gateway.image.repository=opensandbox/ingress \
  --set-string gateway.image.tag=release-1.3.0@sha256:0a141106c6b2e47b264d96ff5dd93a9a6bd4a1867f21e92a896e16d235ecb98a \
  --set gateway.replicaCount=1,gateway.resources.requests.memory=128Mi,gateway.resources.limits.memory=512Mi
wait_for_deployment opensandbox-ingress-gateway
start_forward opensandbox-ingress-gateway
curl --noproxy '*' -fsS --max-time 5 "http://$forward_address/status.ok" > /dev/null
helm -n "$ns" install server "$charts/server" --set server.image.repository=opensandbox/server \
  --set-string server.image.tag=release-1.3.0@sha256:7b7b314cc7e5e9c04f315d7b159ea2fd23cf473b09e9a50079991062a422c160 \
  --set server.resources.requests.memory=256Mi,server.resources.limits.memory=1Gi \
  --set server.gateway.enabled=true --set-string "server.gateway.host=$forward_address" \
  --set-file "configToml=$scratch/server.toml" --set-string 'server.env[0].name=OPENSANDBOX_SERVER_API_KEY' \
  --set-string 'server.env[0].valueFrom.secretKeyRef.name=opensandbox-api-key,server.env[0].valueFrom.secretKeyRef.key=api-key'
for image in "$AGENT_BOARD_TEST_CANCEL_IMAGE" "docker.io/$execd"; do
  run_interruptibly docker exec "$server_node" crictl pull "$image"
done
wait_for_deployment --all
start_forward opensandbox-server
export AGENT_BOARD_TEST_OPENSANDBOX_URL="http://$forward_address"
# Only this isolated live test opts in to plaintext on the literal loopback.
export AGENT_BOARD_TEST_OPENSANDBOX_ALLOW_LOOPBACK_HTTP=true
curl --noproxy '*' -fsS --max-time 5 "$AGENT_BOARD_TEST_OPENSANDBOX_URL/health" > /dev/null
cancel_case=TestLiveOpenSandboxCancelRunProcess
waitpoint_case=TestLiveOpenSandboxWaitpointAcrossRestart
test_status=0
run_interruptibly env NO_PROXY='*' no_proxy='*' go test -json -count=1 -timeout 5m \
  -run "^(${cancel_case}|${waitpoint_case})$" ./internal/app > "$scratch/result.jsonl" || test_status=$?
output_status=0
jq -jr 'select(.Output) | .Output' "$scratch/result.jsonl" || output_status=$?
if (( test_status != 0 )); then exit "$test_status"; fi
if (( output_status != 0 )); then exit "$output_status"; fi
# Go can pass the parent when a required subtest is skipped, or report
# success matching nothing. Require one passing terminal event for each leaf.
for name in "$cancel_case" "$waitpoint_case/split=false" "$waitpoint_case/split=true"; do
  if ! jq -se --arg name "$name" \
    '[.[] | select(.Test == $name and (.Action == "pass" or .Action == "skip" or .Action == "fail")) | .Action] == ["pass"]' \
    "$scratch/result.jsonl" > /dev/null; then
    printf 'OpenSandbox: %s did not pass (skipped or absent)\n' "$name" >&2
    exit 1
  fi
done
