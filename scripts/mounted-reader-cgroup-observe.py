import json
import os
import re
import stat
import subprocess
import sys
from pathlib import Path, PurePosixPath

CGROUPFS = Path('/sys/fs/cgroup')
UNIT = re.compile(r'ab-mounted-reader-[0-9]+-[0-9]+\.service')
NS = re.compile(r'(mnt|cgroup):\[[0-9]+\]')
ESCAPE = re.compile(r'\\(040|011|012|134)')
OPEN = os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC | os.O_NOFOLLOW


def unescape(field):
    return ESCAPE.sub(lambda match: chr(int(match[1], 8)), field)


def mapped_path(unit, target, root):
    # Mountinfo's cgroup root and the membership pathname must be interpreted
    # from this reader's cgroup namespace. Never normalize ../ out of a root.
    if not root.startswith('/') or '..' in root.split('/'):
        return None
    unit = PurePosixPath(unit)
    root = PurePosixPath(root)
    return Path(target) / unit.relative_to(root) if unit.is_relative_to(root) else None


def identity(fd):
    info = os.fstat(fd)
    if not stat.S_ISDIR(info.st_mode):
        raise ValueError('not-directory')
    with open(f'/proc/self/fdinfo/{fd}', encoding='ascii') as handle:
        mount_id, = (line.split()[1] for line in handle if line.startswith('mnt_id:'))
    return {'dev': f'{os.major(info.st_dev)}:{os.minor(info.st_dev)}', 'ino': info.st_ino, 'mount': int(mount_id)}


def probe(path):
    try:
        fd = os.open(path, OPEN)
        try:
            return identity(fd)
        finally:
            os.close(fd)
    except OSError as error:
        return {'errno': error.errno}


def visible_mount(mount_id, mountinfo):
    for line in mountinfo.splitlines():
        before, after = line.split(' - ', 1)
        mid, parent, dev, root, target, _, *optional = before.split(' ')
        if int(mid) == mount_id:
            propagation = [item for item in optional if item.startswith(('shared:', 'master:', 'propagate_from:')) or item == 'unbindable']
            return {'id': mount_id, 'parent': int(parent), 'type': after.split()[0], 'dev': dev,
                    'root': unescape(root), 'target': unescape(target), 'propagation': propagation}
    raise ValueError('mount-id-not-found')


def owned(path, unit):
    return path == unit or path.startswith(unit + '/')


def membership(pid, unit):
    with open(f'/proc/{pid}/cgroup', encoding='ascii') as handle:
        line, = handle.read().splitlines()
    if not line.startswith('0::') or not owned(line[3:], unit):
        return '[outside-owned-unit]'
    path = line[3:]
    if path not in (unit, unit + '/supervisor'):
        return '[unexpected-owned-membership]'
    return path


def namespaces():
    result = {name: os.readlink(f'/proc/self/ns/{name}') for name in ('mnt', 'cgroup')}
    if any(not NS.fullmatch(value) for value in result.values()):
        raise ValueError('bad-namespace-id')
    return result


def view(row, unit, pid):
    row['namespace'] = capture(row, 'namespace', namespaces)
    row['membership'] = capture(row, 'membership', membership, pid, unit)
    row['literal'] = probe(CGROUPFS / unit[1:])
    base = probe(CGROUPFS)
    row['mountpoint_identity'] = base
    if 'errno' in base:
        return False
    mountinfo = Path('/proc/self/mountinfo').read_text(encoding='utf-8', errors='surrogateescape')
    mount = visible_mount(base['mount'], mountinfo)
    root = mount['root']
    expected_mount = mount['type'] == 'cgroup2' and mount['target'] == str(CGROUPFS) and mount['dev'] == base['dev']
    mapped = mapped_path(unit, mount['target'], root) if expected_mount else None
    parent = visible_mount(mount['parent'], mountinfo) if expected_mount else None
    if parent is not None:
        row['mount_parent'] = {'id': parent['id'], 'propagation': parent['propagation'],
                               'target': parent['target'] if parent['target'] in ('/', '/sys') else '[other-target]'}
    # Restrict logs to the exact unit and the only relevant mount ancestors.
    row['mount'] = {**mount,
                    'root': root if root in ('/', '/system.slice', unit, unit + '/supervisor', '/..') else '[other-root]',
                    'target': mount['target'] if mount['target'] in ('/', '/sys', str(CGROUPFS)) else '[other-target]'}
    if mapped is not None:
        row['mapped'] = row['literal'] if mapped == CGROUPFS / unit[1:] else probe(mapped)
    return (row['namespace'] is not None and expected_mount and root == '/'
            and row['membership'] in (unit, unit + '/supervisor')
            and 'errno' not in row['literal'] and row['literal']['mount'] == base['mount'])


def systemd_status(service, unit, pid, row):
    response = subprocess.run(
        ['/usr/bin/systemctl', 'show', '--property=ControlGroup,MainPID,ActiveState', '--', service],
        check=True, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, timeout=2,
    )
    reported = dict(line.split('=', 1) for line in response.stdout.splitlines())
    current = reported.get('ControlGroup', '')
    state = reported.get('ActiveState', '')
    main_pid = int(reported.get('MainPID', '0'))
    row['systemd'] = {'ControlGroup': unit if current == unit else '[unexpected-unit-path]',
                     'MainPID': main_pid if main_pid in (0, pid) else '[different-pid]',
                     'ActiveState': state if state in ('activating', 'active', 'deactivating', 'failed', 'inactive') else '[unknown-state]'}
    return current == unit and main_pid == pid and state in ('activating', 'active', 'deactivating')


def capture(row, field, action, *args):
    try:
        return action(*args)
    except OSError as error:
        row[field + '_errno'] = error.errno
    except subprocess.TimeoutExpired:
        row[field + '_error'] = 'timeout'
    except subprocess.CalledProcessError as error:
        row[field + '_exit'] = error.returncode
    except (KeyError, ValueError):
        row[field + '_error'] = 'invalid-observation'

def views_agree(inner, outer):
    return (inner['observer'] == 'inner' and inner['ok'] is True
            and all(inner[key] == outer[key] for key in ('stage', 'unit', 'supervisor_pid', 'membership'))
            and inner['namespace']['cgroup'] == outer['namespace']['cgroup']
            and all(inner['literal'][key] == outer['literal'][key] for key in ('dev', 'ino')))



def main(args):
    mode, service, stage, pid_arg, *pins = args
    if not UNIT.fullmatch(service) or not pid_arg.isascii() or not pid_arg.isdecimal() or int(pid_arg) <= 1:
        return 1
    unit = '/system.slice/' + service
    pid = int(pid_arg)
    row = {'observer': mode, 'stage': stage, 'unit': unit, 'supervisor_pid': pid}
    ok = False
    if mode == 'inner' and len(pins) == 1 and os.getppid() == pid:
        if pins[0] != '-':
            row['pinned'] = capture(row, 'pinned', identity, int(pins[0]))
        valid_view = capture(row, 'view', view, row, unit, pid)
        ok = bool(valid_view and row.get('pinned') == row['literal'])
    elif mode == 'outer' and len(pins) == 1:
        # Preserve the filesystem view even when the manager disagrees about
        # the unit or is unavailable. Neither observation can substitute for the other.
        valid_view = capture(row, 'view', view, row, unit, pid)
        valid_status = capture(row, 'systemd', systemd_status, service, unit, pid, row)
        row['views_agree'] = bool(valid_view and capture(row, 'comparison', lambda: views_agree(json.loads(pins[0]), row)))
        ok = bool(valid_status and row['views_agree'])
    row['ok'] = ok
    print('mounted cgroup observation ' + json.dumps(row, sort_keys=True), flush=True)
    return 0 if ok else 1


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
