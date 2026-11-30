"""Bounded, read-only Linux pipe-holder evidence for isolated test diagnostics.

The caller chooses PIDs; no process is signalled, reaped, or inspected for
arguments, environment, or pipe contents. Results are point-in-time evidence,
not proof that a pipe has reached EOF or that all holders were inspected.
"""
import os
from pathlib import Path
import re


_PIPE = re.compile(r'pipe:\[(\d+)\]\Z')


def _identity(path):
    # comm is parenthesized and can contain spaces or closing parentheses.
    data = (path / 'stat').read_text(encoding='utf-8')
    end = data.rfind(')')
    if end < 0 or '(' not in data[:end]:
        raise ValueError('malformed process stat')
    fields = data[end + 1:].split()
    if len(fields) < 20 or len(fields[0]) != 1:
        raise ValueError('malformed process stat')
    parent, start = int(fields[1]), int(fields[19])
    if parent < 0 or start < 0:
        raise ValueError('malformed process stat')
    return parent, start, fields[0]


def _access(path):
    flags = None
    for line in path.read_text(encoding='ascii').splitlines():
        key, separator, value = line.partition(':')
        if key == 'flags' and separator:
            if flags is not None:
                raise ValueError('duplicate flags')
            value = value.strip()
            if not re.fullmatch(r'[0-7]+', value):
                raise ValueError('invalid flags')
            flags = int(value, 8)
    if flags is None:
        raise ValueError('missing flags')
    mode = flags & os.O_ACCMODE
    if mode not in (os.O_RDONLY, os.O_WRONLY, os.O_RDWR):
        raise ValueError('invalid access mode')
    return mode


def snapshot_pipe_writers(processes, pipe_inodes, *, max_pids, max_fds, max_inodes, proc_root='/proc'):
    """Return best-effort observed writer candidates and incomplete-scan reasons.

    Processes are (pid, expected start ticks) pairs. Limits bound entries
    examined, not filesystem latency. Even matching observations can race with
    descriptor reuse, including reuse of the same pipe inode (ABA).
    Empty results never prove EOF. Inaccessible or changing observations are
    represented as unknown without embedding process-controlled text.
    """
    if any(type(limit) is not int or limit <= 0 for limit in (max_pids, max_fds, max_inodes)):
        raise ValueError('scan bounds must be positive integers')
    inodes = set()
    for index, inode in enumerate(pipe_inodes):
        if index >= max_inodes:
            raise ValueError('pipe identity limit exceeded')
        if type(inode) is not int or inode <= 0:
            raise ValueError('pipe identities must be positive integers')
        inodes.add(inode)
    result = {'writers': [], 'incomplete': False, 'unknown': []}

    def unknown(reason):
        result['incomplete'] = True
        if reason not in result['unknown']:
            result['unknown'].append(reason)

    seen = set()
    fd_count = 0
    for index, process in enumerate(processes):
        if index >= max_pids:
            unknown('pid_limit')
            break
        if (type(process) not in (tuple, list) or len(process) != 2 or
                type(process[0]) is not int or process[0] <= 0 or
                type(process[1]) is not int or process[1] < 0):
            unknown('invalid_pid_selection')
            continue
        pid, expected_start = process
        if pid in seen:
            unknown('invalid_pid_selection')
            continue
        seen.add(pid)
        path = Path(proc_root) / str(pid)
        matches = []
        try:
            before = _identity(path)
            if before[1] != expected_start:
                unknown('process_changed')
                continue
            with os.scandir(path / 'fd') as entries:
                for entry in entries:
                    if fd_count >= max_fds:
                        unknown('fd_limit')
                        break
                    fd_count += 1
                    if not entry.name.isdecimal():
                        unknown('invalid_fd_entry')
                        continue
                    try:
                        target = os.readlink(entry.path)
                        match = _PIPE.fullmatch(target)
                        if not match or int(match.group(1)) not in inodes:
                            continue
                        mode = _access(path / 'fdinfo' / entry.name)
                        # Re-read the link so descriptor reuse is not reported as a match.
                        if os.readlink(entry.path) != target:
                            unknown('fd_changed')
                            continue
                        if mode in (os.O_WRONLY, os.O_RDWR):
                            matches.append({'pid': pid, 'ppid': before[0], 'start_ticks': before[1],
                                            'fd': int(entry.name), 'pipe_inode': int(match.group(1))})
                    except (OSError, ValueError, UnicodeError):
                        unknown('fd_unavailable')
            if _identity(path)[:2] != before[:2]:
                unknown('process_changed')
            else:
                result['writers'].extend(matches)
        except (OSError, ValueError, UnicodeError):
            unknown('process_unavailable')
    return result
