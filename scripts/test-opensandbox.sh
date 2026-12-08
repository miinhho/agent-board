#!/usr/bin/env bash
# Run on a disposable Linux/amd64 Docker host, with release-1.3.0 charts.
set -euo pipefail
umask 077
charts=$(realpath "${1:?path to manifests/charts}")
scratch=$(mktemp -d)
cluster="ab-open-${RANDOM}-$$"
export PATH="$scratch:$PATH" KUBECONFIG="$scratch/kubeconfig"
forwards=()
cleanup() {
  if (( ${#forwards[@]} )); then kill "${forwards[@]}" 2>/dev/null || true; fi
  if [[ -x "$scratch/k3d" ]]; then k3d cluster delete "$cluster"; fi
  rm -rf "$scratch"
}
trap cleanup EXIT
trap 'exit 1' INT TERM

fetch() {
  curl -fsSL --retry 3 -o "$scratch/$1" "$2"
  (cd "$scratch" && echo "$3  $1" | sha256sum -c -)
}
fetch k3d https://github.com/k3d-io/k3d/releases/download/v5.8.3/k3d-linux-amd64 dbaa79a76ace7f4ca230a1ff41dc7d8a5036a8ad0309e9c54f9bf3836dbe853e
fetch kubectl https://dl.k8s.io/release/v1.34.3/bin/linux/amd64/kubectl ab60ca5f0fd60c1eb81b52909e67060e3ba0bd27e55a8ac147cbc2172ff14212
fetch helm.tgz https://get.helm.sh/helm-v3.19.4-linux-amd64.tar.gz 759c656fbd9c11e6a47784ecbeac6ad1eb16a9e76d202e51163ab78504848862
tar xzf "$scratch/helm.tgz" -C "$scratch" --strip-components=1 linux-amd64/helm
chmod +x "$scratch"/{k3d,kubectl}

k3d cluster create "$cluster" --image rancher/k3s:v1.34.3-k3s1 --servers 1 --agents 0 --no-lb \
  --api-port 127.0.0.1:16443 --k3s-arg '--disable=traefik,servicelb,metrics-server@server:*' \
  --kubeconfig-update-default=false --kubeconfig-switch-context=false --wait --timeout 2m
k3d kubeconfig get "$cluster" > "$KUBECONFIG"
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
helm -n "$ns" install server "$charts/server" --set server.image.repository=opensandbox/server \
  --set-string server.image.tag=release-1.3.0@sha256:7b7b314cc7e5e9c04f315d7b159ea2fd23cf473b09e9a50079991062a422c160 \
  --set server.resources.requests.memory=256Mi,server.resources.limits.memory=1Gi \
  --set server.gateway.enabled=true --set-string server.gateway.host=127.0.0.1:18081 \
  --set-file "configToml=$scratch/server.toml" --set-string 'server.env[0].name=OPENSANDBOX_SERVER_API_KEY' \
  --set-string 'server.env[0].valueFrom.secretKeyRef.name=opensandbox-api-key,server.env[0].valueFrom.secretKeyRef.key=api-key'
export AGENT_BOARD_TEST_CANCEL_IMAGE='docker.io/library/ubuntu:24.04@sha256:168a88cc61bdd95c8f871e3903d4e0a525e340c2b28a70dadd6d1503ecc7c391'
for image in "$AGENT_BOARD_TEST_CANCEL_IMAGE" "docker.io/$execd"; do
  docker exec "k3d-$cluster-server-0" crictl pull "$image"
done
if ! kubectl -n "$ns" wait --for=condition=Available deployment --all --timeout=150s; then
  kubectl -n "$ns" get pods,events
  exit 1
fi
for service_port in opensandbox-server:18080 opensandbox-ingress-gateway:18081; do
  port=${service_port##*:}
  kubectl -n "$ns" port-forward --address 127.0.0.1 "svc/${service_port%:*}" "$port:80" > "$scratch/forward-$port" 2>&1 &
  forwards+=("$!")
  for ((n=0; n<100; n++)); do
    grep -q '^Forwarding from ' "$scratch/forward-$port" && break
    kill -0 "$!" || { cat "$scratch/forward-$port"; exit 1; }
    sleep 0.1
  done
  grep -q '^Forwarding from ' "$scratch/forward-$port"
done
export AGENT_BOARD_TEST_OPENSANDBOX_URL=http://127.0.0.1:18080
name=TestLiveOpenSandboxCancelRunProcess
go test -json -count=1 -timeout 90s -run "^${name}$" ./internal/app | tee "$scratch/result.jsonl" | jq -jr 'select(.Output) | .Output'
# go test alone exits zero for a skipped or absent test.
jq -se --arg name "$name" 'any(.[]; .Test == $name and .Action == "pass")' "$scratch/result.jsonl" > /dev/null
