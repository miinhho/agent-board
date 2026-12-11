#!/usr/bin/env bash
set -euo pipefail
umask 077
scratch=${1:?} run=${2:?} node=${3:?} tag=${4:?} runner=${5:?} probe=${6:?} kctl=${7:?} docker=${8:?}
[[ ${AB_MOUNTED_RUNTIME_APPROVED:-} == 1 && "$DOCKER_HOST" == "unix://$runner/daemon.sock" && "$run" =~ ^ab-mounted-[0-9a-f]{24}$ ]]
[[ "$scratch" == "$runner"/mounted-reader-* && -f "$scratch/kubeconfig" && "$node" =~ ^[0-9a-f]{64}$ ]]
label=agent-board.opensandbox-test
slot=/etc/agent-board/inputs/vault.json
stage="$runner/host-staging/$run"
pack="$stage/file"
owned_stage=0
created_ns=0
pods=()

d() { timeout -k 2s 20s "$docker" "$@"; }
k() { timeout -k 2s 10s "$kctl" --kubeconfig "$scratch/kubeconfig" "$@"; }
n() { d exec "$node" "$@"; }
ctr() { n ctr --namespace k8s.io "$@"; }
wait_for_probe_image() {
  local image=$1 expected=$2 attempt evidence
  # ctr import/tag and CRI publication are separate; bound the same readiness
  # check used by the provider harness, but require this exact config ID.
  for attempt in {1..10}; do
    if evidence=$(timeout --foreground -k 1s 2s "$docker" exec "$node" crictl inspecti "$image" 2>/dev/null); then
      jq -e --arg id "$expected" '.status.id == $id' <<< "$evidence" >/dev/null
      return $?
    fi
    sleep 0.2
  done
  printf 'mounted runtime CRI did not publish the probe image\n' >&2
  return 1
}

reap_probe() {
  local id=$1 listed
  listed=$(n crictl ps -a --id "$id" -o json) || return 1
  if jq -e '.containers | type == "array" and length == 0' <<< "$listed" >/dev/null; then
    return 0
  fi
  jq -e --arg id "$id" --arg ns "$run" '
    .containers | select(length == 1) | .[0] | .id == $id and
    .labels["io.kubernetes.pod.namespace"] == $ns and .metadata.name == "probe" and .state == "CONTAINER_EXITED"' \
    <<< "$listed" >/dev/null || return 1
  # Kubelet may remove it concurrently. Absence, not the rm reply, decides.
  n crictl rm "$id" >/dev/null || :
  listed=$(n crictl ps -a --id "$id" -o json) || return 1
  jq -e '.containers | type == "array" and length == 0' <<< "$listed" >/dev/null
}

cleanup() {
  local status=$? failure=0 containers pod gone
  trap '' HUP INT TERM
  if (( created_ns )); then
    # Reconcile by the owned namespace even if a create committed before its reply.
    k delete namespace "$run" --ignore-not-found --wait=true --timeout=8s >/dev/null || failure=1
    gone=$(k get namespace "$run" --ignore-not-found -o name) || failure=1
    [[ -z ${gone:-} ]] || failure=1
    if (( failure == 0 )); then
      for pod in "${pods[@]}"; do
        reap_probe "$pod" || failure=1
      done
    fi
  fi
  containers=$(d ps -aq --filter "label=$label=$run" --filter "label=agent-board.mounted-probe=$run") || failure=1
  if [[ -n ${containers:-} ]]; then
    mapfile -t ids <<< "$containers"
    d rm -f "${ids[@]}" >/dev/null || failure=1
  fi
  containers=$(d ps -aq --filter "label=agent-board.mounted-probe=$run") || failure=1
  if [[ -n ${containers:-} ]]; then
    failure=1 # Do not unseal or remove a source with a potentially live mount.
  elif (( failure == 0 && owned_stage )); then
    # Record the exact enrolled inode, not just the name, before releasing it.
    if sudo -n test -f "$pack"; then
      if [[ $(sudo -n stat -c '%d:%i' -- "$pack") == "${source_identity:-}" ]]; then
        sudo -n chattr -i -- "$pack" && sudo -n rm -- "$pack" || failure=1
      else
        failure=1
      fi
    fi
    sudo -n rmdir -- "$stage" || failure=1
    sudo -n test ! -e "$stage" || failure=1
  fi
  if (( failure )); then printf 'mounted runtime case cleanup failed\n' >&2; fi
  if (( status != 0 )); then exit "$status"; fi
  if (( failure == 0 )); then printf 'mounted runtime case cleanup complete\n'; fi
  exit "$failure"
}
trap cleanup EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

# Build one OCI image by construction. Docker's legacy loader gets the same
# config and identical layer; containerd receives the digest-bearing OCI layout.
layout="$scratch/oci"
fs="$scratch/rootfs"
mkdir -p "$layout/blobs/sha256" "$fs/etc/agent-board/inputs"
install -m 0555 "$probe" "$fs/probe"
printf 'probe:x:27203:27209::/:/probe\n' > "$fs/etc/passwd"
printf 'reader:x:27209:\ndecoy:x:27210:probe\n' > "$fs/etc/group"
: > "$fs$slot"
chmod 0755 "$fs" "$fs/etc" "$fs/etc/agent-board" "$fs/etc/agent-board/inputs"
chmod 0444 "$fs/etc/passwd" "$fs/etc/group" "$fs$slot"
tar -C "$fs" --sort=name --format=ustar --mtime=@0 --owner=0 --group=0 --numeric-owner -cf "$scratch/rootfs.tar" .
blob() {
  local sha
  sha=$(sha256sum "$1"); sha=${sha%% *}
  cp -- "$1" "$layout/blobs/sha256/$sha"
  printf 'sha256:%s' "$sha"
}
layer=$(blob "$scratch/rootfs.tar")
layer_size=$(stat -c '%s' "$scratch/rootfs.tar")
jq -n --arg layer "$layer" --arg label "$label" --arg run "$run" '
  {architecture:"amd64",os:"linux",config:{Entrypoint:["/probe"],User:"27203:27209",Labels:{($label):$run}},
   rootfs:{type:"layers",diff_ids:[$layer]}}' > "$scratch/config.json"
config=$(blob "$scratch/config.json")
config_size=$(stat -c '%s' "$scratch/config.json")
jq -n --arg layer "$layer" --argjson ls "$layer_size" --arg config "$config" --argjson cs "$config_size" '
  {schemaVersion:2,mediaType:"application/vnd.oci.image.manifest.v1+json",
   config:{mediaType:"application/vnd.oci.image.config.v1+json",digest:$config,size:$cs},
   layers:[{mediaType:"application/vnd.oci.image.layer.v1.tar",digest:$layer,size:$ls}]}' > "$scratch/image.json"
manifest=$(blob "$scratch/image.json")
manifest_size=$(stat -c '%s' "$scratch/image.json")
ref="${tag%:*}@$manifest"
printf '{"imageLayoutVersion":"1.0.0"}\n' > "$layout/oci-layout"
jq -n --arg digest "$manifest" --argjson size "$manifest_size" --arg name "$tag" '
  {schemaVersion:2,manifests:[{mediaType:"application/vnd.oci.image.manifest.v1+json",digest:$digest,size:$size,
   platform:{os:"linux",architecture:"amd64"},annotations:{"org.opencontainers.image.ref.name":$name,"io.containerd.image.name":$name}}]}' > "$layout/index.json"
tar -C "$layout" -cf "$scratch/oci.tar" oci-layout index.json blobs
jq -n --arg tag "$tag" --arg config "blobs/sha256/${config#*:}" --arg layer "blobs/sha256/${layer#*:}" '
  [{Config:$config,RepoTags:[$tag],Layers:[$layer]}]' > "$layout/manifest.json"
tar -C "$layout" -cf "$scratch/docker.tar" manifest.json blobs
elf=$(sha256sum "$probe"); elf=${elf%% *}
d load --input "$scratch/docker.tar" >/dev/null
[[ $(d image inspect --format '{{.Id}}' "$tag") == "$config" ]]
d cp "$scratch/oci.tar" "$node:/tmp/$run.oci.tar"
ctr images import --digests --platform linux/amd64 "/tmp/$run.oci.tar" >/dev/null
n rm -- "/tmp/$run.oci.tar"
# Bind the Pod to a digest-only, local name. Reject a conflicting resolved record.
image_inventory() { ctr images ls | awk 'NR>1 {print $1, $2, $3}' | LC_ALL=C sort; }
manifest_of() { awk -v name="$1" '$1==name { if (++matches != 1 || $2!="application/vnd.oci.image.manifest.v1+json") exit 1; print $3 } END { if (matches!=1) exit 1 }' "$2"; }
image_inventory > "$scratch/imported-images"
if ! grep -Fq "$ref " "$scratch/imported-images"; then
  [[ $(manifest_of "$tag" "$scratch/imported-images") == "$manifest" ]]
  ctr images tag "$tag" "$ref" >/dev/null
fi
wait_for_probe_image "$ref" "$config"
# Preload the exact K3s release's configured pause image before freezing the
# image store. The probe reference itself is never pulled.
pause=docker.io/rancher/mirrored-pause:3.6
n crictl pull "$pause" >/dev/null
n crictl inspecti "$pause" >/dev/null
image_inventory > "$scratch/images-before"
[[ $(manifest_of "$ref" "$scratch/images-before") == "$manifest" ]]
printf 'mounted image elf=sha256:%s manifest=%s config=%s layer=%s\n' "$elf" "$manifest" "$config" "$layer"

# Provision only after both runtimes have the image. Root is confined to the
# fixture-owned staging subtree; no source or challenge goes into the image.
[[ $(findmnt -T "$runner/host-staging" -n -o FSTYPE) == ext4 ]]
[[ $(sudo -n stat -c '%u:%a:%F' -- "$runner/host-staging") == '0:700:directory' ]]
sudo -n mkdir -m 0700 -- "$stage"
owned_stage=1
head -c 32 /dev/urandom > "$scratch/challenge"
challenge=$(sha256sum "$scratch/challenge"); challenge=${challenge%% *}
sudo -n install -o 0 -g 27209 -m 0440 -- "$scratch/challenge" "$pack"
source_identity=$(sudo -n stat -c '%d:%i' -- "$pack")
[[ $(sudo -n stat -c '%u:%g:%a:%h' -- "$pack") == '0:27209:440:1' ]]
sudo -n chattr +i -- "$pack"
[[ $(sudo -n lsattr -d -- "$pack") =~ ^[^[:space:]]*i[^[:space:]]*[[:space:]] ]]

verify_probe() {
  local name=$1 want=$2 log=$3
  jq -es --arg name "$name" --arg result "$want" --arg challenge "$challenge" '
    select(length == 1) | .[0] as $p | $p.Case == $name and $p.Result == $result and
    $p.Self == "1" and (if $result == "opened" then $p.ACLAbsent and $p.Digest == $challenge
    else $p.Digest == "" and ($p.ACLAbsent | not) end)' "$log" >/dev/null
}
for name in docker_private_file docker_writable_file; do
  bind="type=bind,src=$pack,dst=$slot,bind-propagation=rprivate"
  expect=0 result=opened ro=true
  if [[ $name == docker_private_file ]]; then bind+=,readonly; else expect=2 result=custody ro=false; fi
  id=$(d create --pull never --name "$run-${name//_/-}" --label "$label=$run" --label "agent-board.mounted-probe=$run" \
    --network none --user 27203:27209 --cap-drop ALL --security-opt no-new-privileges=true --mount "$bind" "$config" "$name")
  d start "$id" > /dev/null
  [[ $(d wait "$id") == "$expect" ]]
  d inspect "$id" | jq -e --arg image "$config" --arg pack "$pack" --arg slot "$slot" --argjson ro "$ro" --argjson exit "$expect" '
    select(length == 1) | .[0] as $c | $c.Image == $image and $c.State.Status == "exited" and
    $c.State.ExitCode == $exit and ($c.State.OOMKilled | not) and $c.State.Error == "" and
    [$c.Mounts[] | select(.Destination==$slot)] == [$c.Mounts[] | select(.Destination==$slot and
      .Source==$pack and .Type=="bind" and .Propagation=="rprivate" and .RW==($ro|not))] and
    ([$c.Mounts[] | select(.Destination==$slot)] | length) == 1' >/dev/null
  d logs "$id" > "$scratch/probe.jsonl"
  verify_probe "$name" "$result" "$scratch/probe.jsonl"
  [[ $(jq -r '"\(.Device):\(.Inode)"' "$scratch/probe.jsonl") == "$source_identity" ]]
  [[ $(sudo -n stat -c '%d:%i' -- "$pack") == "$source_identity" ]]
  jq -c 'del(.Digest)' "$scratch/probe.jsonl"
  printf 'mounted-reader/%s=%s container=%s\n' "$name" "$result" "$id"
done

node_name=$(k get nodes -o json | jq -er '.items | select(length==1) | .[0] | select(.status.features.supplementalGroupsPolicy==true) | .metadata.name')
created_ns=1
k create namespace "$run" >/dev/null
# Direct API object only in this owned cluster; no enrollment/policy imitation.
secret=$(jq -n --arg name "$run" --arg val "$(base64 -w0 "$scratch/challenge")" '
  {apiVersion:"v1",kind:"Secret",metadata:{name:$name},immutable:true,data:{"vault.json":$val}}' |
  k -n "$run" create -f - -o jsonpath='{.metadata.uid}')
[[ -n "$secret" ]]
for name in k3s_secret_subpath k3s_secret_directory; do
  pod=${name//_/-}
  mount=$slot sub='vault.json' expect=0 result=opened
  if [[ $name == k3s_secret_directory ]]; then mount=${slot%/*}; sub=''; expect=2 result=custody; fi
  uid=$(jq -n --arg pod "$pod" --arg node "$node_name" --arg name "$name" --arg image "$ref" --arg mount "$mount" --arg sub "$sub" --arg secret "$run" '
    {apiVersion:"v1",kind:"Pod",metadata:{name:$pod},spec:{nodeName:$node,automountServiceAccountToken:false,restartPolicy:"Never",
     hostPID:false,shareProcessNamespace:false,securityContext:{runAsUser:27203,runAsGroup:27209,runAsNonRoot:true,fsGroup:27209,supplementalGroupsPolicy:"Strict"},
     containers:[{name:"probe",image:$image,imagePullPolicy:"Never",args:[$name],securityContext:{allowPrivilegeEscalation:false,
       privileged:false,capabilities:{drop:["ALL"]},seccompProfile:{type:"RuntimeDefault"}},
       volumeMounts:[({name:"input",mountPath:$mount,readOnly:true,mountPropagation:"None"} + if $sub=="" then {} else {subPath:$sub} end)]}],
     volumes:[{name:"input",secret:{secretName:$secret,optional:false,defaultMode:288,items:[{key:"vault.json",path:"vault.json"}]}}]}}' |
    k -n "$run" create -f - -o jsonpath='{.metadata.uid}')
  [[ -n "$uid" ]]
  # Observe either terminal phase. A launch/setup error cannot satisfy this predicate.
  k -n "$run" wait --for=jsonpath='{.status.containerStatuses[0].state.terminated.finishedAt}' --timeout=9s "pod/$pod" >/dev/null
  k -n "$run" get pod "$pod" -o json > "$scratch/pod.json"
  id=$(jq -er --arg uid "$uid" --arg node "$node_name" --arg image "$ref" --argjson exit "$expect" '
    select(.metadata.uid==$uid and .spec.nodeName==$node and .spec.containers[0].image==$image and
      (.status.containerStatuses|length)==1) |
    .status.containerStatuses[0] | select(.name=="probe" and .restartCount==0 and
    .state.terminated.exitCode==$exit and .state.terminated.signal==null and .state.terminated.reason!="OOMKilled") |
    .containerID | select(startswith("containerd://")) | ltrimstr("containerd://")' "$scratch/pod.json")
  [[ "$id" =~ ^[0-9a-f]{64}$ ]]
  n crictl inspect "$id" > "$scratch/cri.json"
  jq -e --arg uid "$uid" --arg id "$id" --arg image "$ref" --argjson exit "$expect" '
    . as $c | .status | .id==$id and .labels["io.kubernetes.pod.uid"]==$uid and .metadata.name=="probe" and
    $c.info.config.image.user_specified_image==$image and .state=="CONTAINER_EXITED" and .exitCode==$exit' "$scratch/cri.json" >/dev/null
  ctr containers info "$id" > "$scratch/container.json"
  selected=$(jq -er '.Image | select(length>0)' "$scratch/container.json")
  snapshotter=$(jq -er '.Snapshotter | select(length>0)' "$scratch/container.json")
  snap=$(jq -er '.SnapshotKey | select(length>0)' "$scratch/container.json")
  image_inventory > "$scratch/images-after"
  cmp -s "$scratch/images-before" "$scratch/images-after"
  [[ $(manifest_of "$selected" "$scratch/images-before") == "$manifest" && $(manifest_of "$selected" "$scratch/images-after") == "$manifest" ]]
  ctr snapshots --snapshotter "$snapshotter" info "$snap" | jq -e --arg parent "$layer" '.Parent==$parent' >/dev/null
  [[ $(k -n "$run" get secret "$run" -o jsonpath='{.metadata.uid}:{.immutable}') == "$secret:true" ]]
  k -n "$run" logs "$pod" -c probe > "$scratch/probe.jsonl"
  verify_probe "$name" "$result" "$scratch/probe.jsonl"
  if [[ $name == k3s_secret_subpath ]]; then
    source_path=$(jq -er --arg slot "$slot" '
      [.info.runtimeSpec.mounts[] | select(.destination==$slot and (.options|index("ro")))] |
      select(length==1) | .[0].source' "$scratch/cri.json")
    [[ "$source_path" =~ ^/var/lib/kubelet/pods/"$uid"/volume-subpaths/input/probe/[0-9]+$ ]]
  fi
  jq -c 'del(.Digest)' "$scratch/probe.jsonl"
  [[ $(k -n "$run" get pod "$pod" -o jsonpath='{.metadata.uid}:{.status.containerStatuses[0].containerID}') == "$uid:containerd://$id" ]]
  pods+=("$id")
  printf 'mounted-reader/%s=%s pod=%s container=%s image=%s snapshot=%s\n' "$name" "$result" "$uid" "$id" "$manifest" "$snap"
done
