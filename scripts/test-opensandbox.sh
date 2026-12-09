#!/usr/bin/env bash
# Run on a disposable Linux/amd64 Docker host, with release-1.3.0 charts.
set -euo pipefail
umask 077
charts=$(realpath "${1:?path to manifests/charts}")
scratch=$(mktemp -d)
export PATH="$scratch:$PATH" KUBECONFIG="$scratch/kubeconfig" TMPDIR="$scratch"
forwards=()
network_name=
network_label=agent-board.opensandbox-test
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
    remove_owned network "$network_name" "$network_label=$cluster"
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

# Use a separately owned network so even a create failure before k3d records
# any nodes cannot strand it. Do not let k3d reuse a pre-existing cluster.
existing=$(docker ps -aq --filter "label=k3d.cluster=$cluster")
if [[ -n "$existing" ]]; then
  printf 'OpenSandbox: refusing to use existing cluster %s\n' "$cluster" >&2
  exit 1
fi
network_name="k3d-$cluster"
docker network create --label "$network_label=$cluster" "$network_name" > /dev/null
create_attempted=true
run_interruptibly k3d cluster create "$cluster" --image rancher/k3s:v1.34.3-k3s1 \
  --servers 1 --agents 0 --no-lb --network "$network_name" \
  --api-port 127.0.0.1:0 --k3s-arg '--disable=traefik,servicelb,metrics-server@server:*' \
  --kubeconfig-update-default=false --kubeconfig-switch-context=false --wait --timeout 2m
# Docker publishes the API port atomically; k3d 5.8.3 writes the requested
# port (0) to its kubeconfig. Change only the URL, retaining k3d's TLS settings.
api_address=$(docker port "k3d-$cluster-server-0" 6443/tcp)
if [[ ! "$api_address" =~ ^127\.0\.0\.1:[1-9][0-9]{0,4}$ ]]; then
  printf 'OpenSandbox: expected one loopback API address for %s, got %q\n' "$cluster" "$api_address" >&2
  exit 1
fi
k3d kubeconfig get "$cluster" > "$KUBECONFIG"
kubectl config set-cluster "k3d-$cluster" --server="https://$api_address"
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
export AGENT_BOARD_TEST_CANCEL_IMAGE='docker.io/library/ubuntu:24.04@sha256:168a88cc61bdd95c8f871e3903d4e0a525e340c2b28a70dadd6d1503ecc7c391'
for image in "$AGENT_BOARD_TEST_CANCEL_IMAGE" "docker.io/$execd"; do
  run_interruptibly docker exec "k3d-$cluster-server-0" crictl pull "$image"
done
wait_for_deployment --all
start_forward opensandbox-server
export AGENT_BOARD_TEST_OPENSANDBOX_URL="http://$forward_address"
# Only this isolated live test opts in to plaintext on the literal loopback.
export AGENT_BOARD_TEST_OPENSANDBOX_ALLOW_LOOPBACK_HTTP=true
curl --noproxy '*' -fsS --max-time 5 "$AGENT_BOARD_TEST_OPENSANDBOX_URL/health" > /dev/null
name=TestLiveOpenSandboxCancelRunProcess
test_status=0
run_interruptibly go test -json -count=1 -timeout 90s -run "^${name}$" ./internal/app \
  > "$scratch/result.jsonl" || test_status=$?
output_status=0
jq -jr 'select(.Output) | .Output' "$scratch/result.jsonl" || output_status=$?
if (( test_status != 0 )); then exit "$test_status"; fi
if (( output_status != 0 )); then exit "$output_status"; fi
# go test alone exits zero for a skipped or absent test.
if ! jq -se --arg name "$name" 'any(.[]; .Test == $name and .Action == "pass")' "$scratch/result.jsonl" > /dev/null; then
  printf 'OpenSandbox: %s did not pass (skipped or absent)\n' "$name" >&2
  exit 1
fi
