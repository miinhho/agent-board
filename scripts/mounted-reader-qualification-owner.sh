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
IFS= read -r membership < "/proc/$$/cgroup"
[[ "$membership" =~ ^0::(/system\.slice/ab-mounted-reader-[0-9]+-[0-9]+\.service)/supervisor$ ]]
cgroup=${BASH_REMATCH[1]}
cgroup_fs="/sys/fs/cgroup$cgroup"
service=${cgroup##*/}
pin_fd=
diagnostic_bad=0
checkpoint() {
  local stage=$1 reply= failed=0
  /usr/bin/python3 -I "$tools/mounted-reader-cgroup-observe.py" inner "$service" "$stage" "$$" "${pin_fd:--}" || failed=1
  printf 'mounted cgroup observation request %s %s\n' "$stage" "$$"
  if ! IFS= read -r -t 8 reply || [[ "$reply" != "$stage $$ 0" ]]; then
    printf 'mounted cgroup outer observation refused: stage=%s\n' "$stage" >&2
    failed=1
  fi
  (( failed == 0 )) || diagnostic_bad=1
  return "$failed"
}
if ! exec {pin_fd}<"$cgroup_fs"; then pin_fd=; fi
checkpoint pin
[[ -r "$cgroup_fs/cgroup.events" ]]

keeper= bridge= runtime_pid= daemon= fixture= exercised=0
empty_docker() {
  local ids
  ids=$(timeout -k 1s 3s "$docker" --host "unix://$runner/daemon.sock" "$@") && [[ -z "$ids" ]]
}
audit_owned_cgroup() {
  # The only extra allowed process is this synchronous auditor. Its PID,
  # direct parent, and both live memberships are checked before inventory.
  /usr/bin/python3 -I - "$cgroup" "$$" <<'PY'
import os
import sys
from pathlib import Path


def refuse(category, path, detail):
    raise ValueError(f"category={category} path={str(path)!r} {detail}")


def records(path):
    try:
        return path.read_text(encoding="ascii").splitlines()
    except OSError as error:
        refuse("read", path, f"errno={error.errno}")
    except UnicodeError:
        refuse("decode", path, "expected ASCII inventory")

def membership(pid):
    path = Path(f"/proc/{pid}/cgroup")
    record = records(path)
    if len(record) != 1 or not record[0].startswith("0::/"):
        refuse("membership", path, f"pid={pid} expected one unified record")
    return Path(record[0][3:])


def audit_tree(root, current, expected):
    if not current.is_relative_to(root):
        refuse("outside-unit", current, f"unit={str(root)!r}")
    pending = [root]
    seen = False
    while pending:
        group = pending.pop()
        try:
            with os.scandir(group) as entries:
                pending.extend(Path(entry.path) for entry in entries if entry.is_dir(follow_symlinks=False))
        except OSError as error:
            refuse("enumerate", group, f"errno={error.errno}")
        path = group / "cgroup.procs"
        actual = set()
        for index, record in enumerate(records(path), 1):
            if not record.isdecimal():
                refuse("malformed-member", path, f"record={index}")
            pid = int(record)
            if pid <= 0:
                refuse("unknown-member", path, f"record={index} pid={pid}")
            actual.add(pid)
        required = expected if group == current else set()
        if actual != required:
            refuse("members", path, f"unexpected={sorted(actual - required)} missing={sorted(required - actual)}")
        seen |= group == current
    if not seen:
        refuse("missing-cgroup", current, f"unit={str(root)!r}")


if __name__ == "__main__":
    try:
        unit = Path(sys.argv[1])
        supervisor = int(sys.argv[2])
        auditor = os.getpid()
        if os.getppid() != supervisor:
            refuse("parent", f"/proc/{auditor}", f"parent={os.getppid()} expected={supervisor}")
        current = membership(supervisor)
        if membership(auditor) != current or not current.is_relative_to(unit):
            refuse("membership", current, f"auditor={auditor} supervisor={supervisor} unit={str(unit)!r}")
        cgroup_fs = Path("/sys/fs/cgroup")
        audit_tree(cgroup_fs / unit.relative_to("/"), cgroup_fs / current.relative_to("/"), {supervisor, auditor})
        if membership(supervisor) != current or membership(auditor) != current or os.getppid() != supervisor:
            refuse("placement-changed", current, f"auditor={auditor} supervisor={supervisor}")
    except ValueError as error:
        sys.exit(f"mounted runner cgroup audit refused: {error}")
PY
}
audit_host_mounts() {
  findmnt --kernel --list --json --output TARGET |
    "$tools/jq" -e --arg root "$runner" '
      if (.filesystems | type) != "array" or (.filesystems | length) == 0 then
        error("missing host mount inventory")
      else
        [.filesystems[] | .target |
          if type != "string" or (startswith("/") | not) then error("invalid host mount target")
          elif . == $root or startswith($root + "/") then . else empty end]
      end |
      if length != 0 then error("leftover mounted runner targets: \(join(", "))") else true end
    ' >/dev/null
}
cleanup() {
  local status=$? refused=$diagnostic_bad failed=0 child stopped stage
  trap '' HUP INT TERM
  if [[ -n "$fixture" ]]; then
    kill -TERM "$fixture" 2>/dev/null || :
    wait "$fixture" || failed=1
  fi
  if (( exercised )); then checkpoint fixture || refused=1; fi
  # Once the fixture has used Docker, a stopped daemon is not evidence that
  # it cleaned up. Require these independent observations even on failure.
  if (( exercised )); then
    empty_docker ps -aq && empty_docker volume ls -q &&
      empty_docker network ls --filter type=custom -q || refused=1
  fi
  if [[ -n "$daemon" ]]; then
    kill -TERM "$daemon" 2>/dev/null || :
    wait "$daemon" || failed=1
    checkpoint dockerd || refused=1
  fi
  if [[ -n "$runtime_pid" ]]; then
    kill -TERM "$runtime_pid" 2>/dev/null || :
    wait "$runtime_pid" || failed=1
    checkpoint containerd || refused=1
  fi
  for stage in egress keeper; do
    if [[ "$stage" == egress ]]; then child=$bridge; else child=$keeper; fi
    [[ -n "$child" ]] || continue
    kill -TERM "$child" 2>/dev/null || :
    stopped=0
    wait "$child" || stopped=$?
    [[ $stopped == 0 || $stopped == 143 ]] || failed=1
    checkpoint "$stage" || refused=1
  done
  # Both inventory checks must pass before any recursive removal.
  if ! audit_owned_cgroup; then
    checkpoint audit-refused || :
    refused=1
  fi
  if ! audit_host_mounts; then
    printf 'mounted runner host mount audit refused: root=%s\n' "$runner" >&2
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
' keeper "$runner" </dev/null {pin_fd}<&- &
keeper=$!
for (( attempt=0; attempt<20; attempt++ )); do
  [[ -f "$runner/namespaces-ready" ]] && break
  sleep 0.1
done
[[ -f "$runner/namespaces-ready" ]]
[[ $(readlink "/proc/$keeper/ns/net") != "$(readlink /proc/self/ns/net)" ]]
[[ $(readlink "/proc/$keeper/ns/mnt") != "$(readlink /proc/self/ns/mnt)" ]]
checkpoint before-bridge
# slirp's sandbox makes only / private before lazily detaching its old root.
# Isolate all nested mount peers before slirp runs; keep the host netns for egress.
unshare --mount --propagation private -- /bin/bash -eu -s -- \
  "$(readlink "/proc/$$/ns/mnt")" "$(readlink "/proc/$$/ns/net")" \
  "$slirp" --configure --disable-host-loopback --enable-sandbox --enable-seccomp --ready-fd=3 "$keeper" tap0 \
  3> "$runner/egress-ready" > "$runner/egress.log" 2>&1 {pin_fd}<&- <<'BRIDGE' &
[[ $(readlink "/proc/$$/ns/mnt") != "$1" && $(readlink "/proc/$$/ns/net") == "$2" ]]
shift 2
# Check every mount, but never log unrelated mount paths.
awk '
  { for (i = 7; i <= NF && $i != "-"; i++)
      if ($i ~ /^(shared|master|propagate_from):/ || $i == "unbindable") bad=1
    if (i > NF || $i != "-") bad=1
  }
  END { if (!NR || bad) exit 1 }
' "/proc/$$/mountinfo"
printf 'mounted runner egress recursive-private preflight verified\n'
exec "$@" </dev/null
BRIDGE
bridge=$!
for (( attempt=0; attempt<30; attempt++ )); do
  [[ -s "$runner/egress-ready" ]] && break
  sleep 0.1
done
[[ $(cat "$runner/egress-ready") == 1 ]]
checkpoint bridge-ready
[[ $(readlink "/proc/$bridge/ns/net") == "$(readlink "/proc/$$/ns/net")" ]]
[[ $(readlink "/proc/$bridge/ns/mnt") != "$(readlink "/proc/$$/ns/mnt")" ]]
grep -qx 'mounted runner egress recursive-private preflight verified' "$runner/egress.log"
printf 'mounted runner egress recursive-private preflight verified\n'
# Moby otherwise prefers the VM image's stock containerd socket.
nsenter --target "$keeper" --net --mount "$tools/docker/containerd" \
  --config "$runner/containerd.toml" --root "$runner/docker-data/containerd" \
  --state "$runner/docker-exec/containerd" --address "$runner/containerd.sock" \
  > "$runner/containerd.log" 2>&1 </dev/null {pin_fd}<&- &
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
  --bip 172.30.0.1/24 --default-address-pool base=172.31.0.0/16,size=24 --dns 10.0.2.3 \
  > "$runner/dockerd.log" 2>&1 </dev/null {pin_fd}<&- &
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
# Testcontainers adds a second, fallback network if this daemon has no
# built-in bridge. It stays unused: the node requests only the owned ID.
[[ $(timeout -k 1s 3s "$docker" --host "unix://$runner/daemon.sock" network inspect --format '{{.Name}} {{.Driver}}' bridge) == 'bridge bridge' ]]
checkpoint before-fixture
# The qualification owner is unprivileged. The selected helper in the container
# does not receive sudo, egress tools, the daemon socket or the outer cgroup.
nsenter --target "$keeper" --net --mount setpriv --reuid "$uid" --regid "$gid" --clear-groups \
  /usr/bin/env -i PATH="$PATH" LC_ALL=C HOME="$runner" AB_MOUNTED_RUNTIME_APPROVED=1 \
  "$owner" --mounted-reader "$runner" "$probe" "$scenario" "$kctl" "$tools/docker-check" </dev/null {pin_fd}<&- &
fixture=$!
exercised=1
status=0
wait "$fixture" || status=$?
fixture=
exit "$status"
