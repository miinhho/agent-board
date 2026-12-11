#!/usr/bin/env bash
set -euo pipefail
umask 077

runner=${1:?} tools=${2:?} owner=${3:?} probe=${4:?} scenario=${5:?} uid=${6:?} gid=${7:?}
[[ $# == 7 && $EUID == 0 && $uid =~ ^[1-9][0-9]*$ && $gid =~ ^[1-9][0-9]*$ ]]
[[ "$runner" == /*/mounted-reader-run.* && "$(realpath -- "$runner")" == "$runner" ]]
[[ $(stat -c '%u:%a' -- "$runner") == "$uid:700" && $(findmnt -T "$runner" -n -o FSTYPE) == ext4 ]]
docker="$tools/docker/docker"
slirp="$tools/slirp4netns"
kctl="$tools/kubectl"
export PATH="$tools/docker:$tools:/usr/sbin:/usr/bin:/sbin:/bin"
unit=$(awk -F/ '$NF == "supervisor" && $(NF-1) ~ /^ab-mounted-reader-[0-9]+-[0-9]+\.service$/ {print $0}' /proc/self/cgroup)
[[ "$unit" == 0::/system.slice/ab-mounted-reader-*.service/supervisor ]]
cgroup=${unit#0::}
cgroup=${cgroup%/supervisor}
cgroup_fs="/sys/fs/cgroup$cgroup"
[[ -r "$cgroup_fs/cgroup.events" ]]

keeper= bridge= runtime_pid= daemon= fixture= exercised=0
empty_docker() {
  local ids
  ids=$(timeout -k 1s 3s "$docker" --host "unix://$runner/daemon.sock" "$@") && [[ -z "$ids" ]]
}
cleanup() {
  local status=$? refused=0 failed=0 child stopped
  local -a children
  trap '' HUP INT TERM
  if [[ -n "$fixture" ]]; then
    kill -TERM "$fixture" 2>/dev/null || :
    wait "$fixture" || failed=1
  fi
  # Once the fixture has used Docker, a stopped daemon is not evidence that
  # it cleaned up. Require these independent observations even on failure.
  if (( exercised )); then
    empty_docker ps -aq && empty_docker volume ls -q &&
      empty_docker network ls --filter type=custom -q || refused=1
  fi
  if [[ -n "$daemon" ]]; then
    kill -TERM "$daemon" 2>/dev/null || :
    wait "$daemon" || failed=1
  fi
  if [[ -n "$runtime_pid" ]]; then
    kill -TERM "$runtime_pid" 2>/dev/null || :
    wait "$runtime_pid" || failed=1
  fi
  for child in "$bridge" "$keeper"; do
    [[ -n "$child" ]] || continue
    kill -TERM "$child" 2>/dev/null || :
    stopped=0
    wait "$child" || stopped=$?
    [[ $stopped == 0 || $stopped == 143 ]] || failed=1
  done
  for child in "$cgroup_fs"/*/cgroup.events; do
    if [[ "$child" != "$cgroup_fs/supervisor/cgroup.events" && -e "$child" ]]; then
      grep -qx 'populated 0' "$child" || refused=1
    fi
  done
  # A shim or proxy left in the supervisor's subgroup is also a survivor.
  mapfile -t children < "$cgroup_fs/supervisor/cgroup.procs" || refused=1
  [[ ${#children[@]} == 1 && ${children[0]} == "$$" ]] || refused=1
  mapfile -t children < "$cgroup_fs/cgroup.procs" || refused=1
  [[ ${#children[@]} == 0 ]] || refused=1
  # Check from the host mount namespace after the private keeper and daemon
  # exit. Refuse recursive removal across any leftover mount.
  if ! findmnt -rnlo TARGET | awk -v root="$runner" '$0 == root || index($0, root "/") == 1 { bad=1 } END {exit bad}'; then
    refused=1
  fi
  if (( refused == 0 )); then
    # Never unseal or recursively remove an unknown staged inode.
    if [[ -d "$runner/host-staging" ]]; then rmdir -- "$runner/host-staging" || refused=1; fi
    rm -rf -- "$runner/docker-data" "$runner/docker-exec" "$runner/docker-owner-config" "$runner/private-run" || refused=1
    rm -f -- "$runner/daemon.sock" "$runner/daemon.pid" "$runner/containerd.sock" "$runner/containerd.sock.ttrpc" || refused=1
  fi
  if (( refused != 0 )); then printf 'mounted runner cleanup refused\n' >&2; fi
  if (( status != 0 )); then exit "$status"; fi
  if (( refused != 0 || failed != 0 )); then exit 1; fi
  printf 'mounted runner daemon and network reaped\n'
}
trap cleanup EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

mkdir -m 0700 "$runner/host-staging" "$runner/docker-data" "$runner/docker-exec" "$runner/docker-owner-config"
mkdir -m 0755 "$runner/private-run"
export DOCKER_CONFIG="$runner/docker-owner-config"
[[ $(stat -c '%u:%g:%a' -- "$runner/host-staging") == '0:0:700' ]]
[[ -z $(find "$runner/docker-data" "$runner/docker-exec" -mindepth 1 -print -quit) ]]
printf '{}\n' > "$runner/daemon.json"
printf 'version = 2\ndisabled_plugins = ["io.containerd.grpc.v1.cri"]\n' > "$runner/containerd.toml"
printf 'nameserver 10.0.2.3\n' > "$runner/resolv.conf"
chmod 0644 "$runner/resolv.conf"
# An ordinary child is the namespace keeper. No stock daemon, host bridge,
# host iptables rule, or personal network namespace is used.
unshare --mount --net --propagation private /bin/bash -euc '
  # The bundled runc shim hard-codes /run/containerd/s, independently of
  # containerd --state. Start with a private /run, not the host runtime tree.
  resolver=$(realpath -e /etc/resolv.conf)
  mount --bind -- "$1/private-run" /run
  [[ /run -ef "$1/private-run" && /var/run -ef /run ]]
  [[ $(findmnt -n -U -M /run -o PROPAGATION) == private ]]
  mkdir -m 0700 /run/containerd
  case "$resolver" in
    /run/*)
      install -D -m 0644 -- "$1/resolv.conf" "$resolver"
      ;;
    /etc/*)
      mount --bind -- "$1/resolv.conf" "$resolver"
      ;;
    *) exit 1 ;;
  esac
  cmp -s /etc/resolv.conf "$1/resolv.conf"
  printf "ready\n" > "$1/namespaces-ready"
  exec sleep infinity
' keeper "$runner" &
keeper=$!
for (( attempt=0; attempt<20; attempt++ )); do
  [[ -f "$runner/namespaces-ready" ]] && break
  sleep 0.1
done
[[ -f "$runner/namespaces-ready" ]]
[[ $(readlink "/proc/$keeper/ns/net") != "$(readlink /proc/self/ns/net)" ]]
[[ $(readlink "/proc/$keeper/ns/mnt") != "$(readlink /proc/self/ns/mnt)" ]]
"$slirp" --configure --disable-host-loopback --enable-sandbox --enable-seccomp --ready-fd=3 "$keeper" tap0 \
  3> "$runner/egress-ready" > "$runner/egress.log" 2>&1 &
bridge=$!
for (( attempt=0; attempt<30; attempt++ )); do
  [[ -s "$runner/egress-ready" ]] && break
  sleep 0.1
done
[[ $(cat "$runner/egress-ready") == 1 ]]
# Moby otherwise prefers the VM image's stock containerd socket.
nsenter --target "$keeper" --net --mount "$tools/docker/containerd" \
  --config "$runner/containerd.toml" --root "$runner/docker-data/containerd" \
  --state "$runner/docker-exec/containerd" --address "$runner/containerd.sock" \
  > "$runner/containerd.log" 2>&1 &
runtime_pid=$!
ready=0
for (( attempt=0; attempt<20; attempt++ )); do
  if timeout -k 1s 2s "$tools/docker/ctr" --address "$runner/containerd.sock" version >/dev/null 2>&1; then
    ready=1
    break
  fi
  sleep 0.2
done
(( ready == 1 ))
[[ $(readlink "/proc/$runtime_pid/exe") == "$tools/docker/containerd" ]]
[[ $(stat -c '%u:%g' -- "$runner/containerd.sock") == 0:0 ]]
[[ $(readlink "/proc/$runtime_pid/ns/net") == "$(readlink "/proc/$keeper/ns/net")" ]]
[[ $(readlink "/proc/$runtime_pid/ns/mnt") == "$(readlink "/proc/$keeper/ns/mnt")" ]]
nsenter --target "$keeper" --net --mount "$tools/docker/dockerd" \
  --config-file "$runner/daemon.json" --host "unix://$runner/daemon.sock" --group "$gid" \
  --containerd "$runner/containerd.sock" \
  --data-root "$runner/docker-data" --exec-root "$runner/docker-exec" --pidfile "$runner/daemon.pid" \
  --exec-opt native.cgroupdriver=cgroupfs --cgroup-parent "$cgroup" --default-cgroupns-mode=private \
  --bridge none --default-address-pool base=172.31.0.0/16,size=24 --dns 10.0.2.3 \
  > "$runner/dockerd.log" 2>&1 &
daemon=$!
ready=0
for (( attempt=0; attempt<20; attempt++ )); do
  if actual=$(timeout -k 1s 2s "$docker" --host "unix://$runner/daemon.sock" info --format '{{.DockerRootDir}}' 2>/dev/null) && [[ "$actual" == "$runner/docker-data" ]]; then
    ready=1
    break
  fi
  sleep 0.2
done
(( ready == 1 ))
[[ $(cat "$runner/daemon.pid") == "$daemon" ]]
[[ $(readlink "/proc/$daemon/exe") == "$tools/docker/dockerd" ]]
[[ $(stat -c '%u:%g:%a' -- "$runner/daemon.sock") == "0:$gid:660" ]]
[[ $(readlink "/proc/$daemon/ns/net") == "$(readlink "/proc/$keeper/ns/net")" ]]
[[ $(readlink "/proc/$daemon/ns/mnt") == "$(readlink "/proc/$keeper/ns/mnt")" ]]
empty_docker ps -aq
empty_docker volume ls -q
empty_docker network ls --filter type=custom -q
# The qualification owner is unprivileged. The selected helper in the container
# does not receive sudo, egress tools, the daemon socket or the outer cgroup.
nsenter --target "$keeper" --net --mount setpriv --reuid "$uid" --regid "$gid" --clear-groups \
  /usr/bin/env -i PATH="$PATH" LC_ALL=C HOME="$runner" AB_MOUNTED_RUNTIME_APPROVED=1 \
  "$owner" --mounted-reader "$runner" "$probe" "$scenario" "$kctl" "$tools/docker-check" &
fixture=$!
exercised=1
status=0
wait "$fixture" || status=$?
fixture=
exit "$status"
