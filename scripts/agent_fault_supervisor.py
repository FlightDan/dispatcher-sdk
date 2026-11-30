#!/usr/bin/env python3
"""Contain one test-owned Linux process tree under a subreaper.

Private verifier support, not an SDK API. The supervisor must remain alive until
all descendants have exited. A cleanup timeout is reported as failure; it is
not evidence that cleanup completed. No process outside this supervisor's
current descendant tree is deliberately signalled.
"""
from __future__ import annotations

import argparse
import ctypes
import errno
import json
import os
from pathlib import Path
import select
import shutil
import signal
import subprocess
import sys
import tempfile
import time


def subreaper():
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.prctl(36, 1, 0, 0, 0) != 0:  # PR_SET_CHILD_SUBREAPER
        raise OSError(ctypes.get_errno(), 'PR_SET_CHILD_SUBREAPER failed')


def children(pid):
    # Threads can each own children; include every task, not just the leader.
    result = set()
    try:
        tasks = list(Path('/proc', str(pid), 'task').iterdir())
    except FileNotFoundError:
        return result
    for task in tasks:
        try:
            result.update(map(int, (task / 'children').read_text().split()))
        except FileNotFoundError:
            pass
    return result


def descendants():
    pending = [os.getpid()]
    seen = set(pending)
    edges = []
    while pending:
        parent = pending.pop()
        for child in children(parent):
            if child not in seen:
                seen.add(child)
                pending.append(child)
                edges.append((parent, child))
    return edges


def signal_owned(parent, pid, sig):
    # Only signal direct children of this live subreaper. A descendant whose
    # parent exits is adopted here; an unproven intermediate ancestor is never
    # used as signal authority. pidfd pins the child across the edge check.
    if parent != os.getpid():
        raise RuntimeError('only direct supervisor children may be signalled')
    try:
        fd = os.pidfd_open(pid)
    except ProcessLookupError:
        return False
    try:
        if pid not in children(parent):
            return False
        try:
            signal.pidfd_send_signal(fd, sig)
        except ProcessLookupError:
            return False
        return True
    finally:
        os.close(fd)


def reap():
    count = 0
    while True:
        try:
            pid, _ = os.waitpid(-1, os.WNOHANG)
        except ChildProcessError:
            return count, True
        except InterruptedError:
            continue
        if pid == 0:
            return count, False
        count += 1


def best_effort_report(value):
    try:
        print(json.dumps(value), flush=True)
    except (OSError, ValueError):
        # A vanished controller must never release ownership of a live tree.
        pass


def controller_alive(fd):
    poll = select.poll()
    poll.register(fd, select.POLLIN | select.POLLHUP | select.POLLERR)
    return not poll.poll(0)


def supervise(command, cleanup_seconds, exit_grace, *, controller_fd, synthetic_failure_gate=None,
              inherit_launch_authority=False):
    if sys.platform != 'linux' or not hasattr(os, 'pidfd_open') or not hasattr(signal, 'pidfd_send_signal'):
        raise RuntimeError('Linux pidfds and subreaper support are required')
    # The launcher opens this pidfd on itself before spawning us. Verify both
    # the pinned identity and parent relationship before starting any work.
    info = Path('/proc/self/fdinfo', str(controller_fd)).read_text().splitlines()
    pids = [line.split(':', 1)[1].strip() for line in info if line.startswith('Pid:')]
    if len(pids) != 1 or int(pids[0]) != os.getppid() or not controller_alive(controller_fd):
        raise RuntimeError('launch controller is not the live parent')
    controller_pid = int(pids[0])
    subreaper()
    stopping = [False]
    old_handlers = {}
    def stop(_signum, _frame):
        stopping[0] = True
    for sig in (signal.SIGTERM, signal.SIGINT):
        old_handlers[sig] = signal.signal(sig, stop)
    result = {'root_exit': None, 'reaped': 0, 'kill_signals': 0,
              'cleanup_confirmed': False, 'interrupted': False}
    child = None
    failed = False
    end = None
    try:
        if os.getppid() != controller_pid or not controller_alive(controller_fd):
            raise RuntimeError('launch controller exited before work began')
        if inherit_launch_authority:
            # The verifier validates both pins and their live parent chain in
            # its child. This is a trusted-local launch contract, not a defense
            # against another process controlled by the same user.
            authority_fd = os.pidfd_open(os.getpid())
            try:
                environment = os.environ.copy()
                environment['G06_SUPERVISOR_FD'] = str(authority_fd)
                environment['G06_CONTROLLER_FD'] = str(controller_fd)
                child = subprocess.Popen(command, start_new_session=True,
                    pass_fds=(authority_fd, controller_fd), env=environment)
            finally:
                os.close(authority_fd)
        else:
            child = subprocess.Popen(command, start_new_session=True)
        while child.poll() is None and not stopping[0]:
            if os.getppid() != controller_pid or not controller_alive(controller_fd):
                stopping[0] = True
                break
            time.sleep(.02)
        end = time.monotonic() + cleanup_seconds
        if stopping[0] and child.poll() is None:
            result['interrupted'] = True
            signal_owned(os.getpid(), child.pid, signal.SIGTERM)
            stop_at = min(end, time.monotonic() + 1)
            while child.poll() is None and time.monotonic() < stop_at:
                time.sleep(.02)
        result['root_exit'] = child.poll()
        # Grace is reserved for the original guard's already-admitted cleanup.
        grace_end = min(end, time.monotonic() + exit_grace)
        while time.monotonic() < grace_end:
            n, empty = reap()
            result['reaped'] += n
            if empty:
                result['cleanup_confirmed'] = True
                break
            time.sleep(.02)
    except BaseException as exc:
        if child is None:
            raise
        failed = True
        result['error_type'] = type(exc).__name__
    finally:
        if child is not None:
            if end is None:
                end = time.monotonic() + cleanup_seconds
            # Once a child has been spawned, every exception path stays here
            # until ECHILD is observed. Error reports are best effort. An
            # unobservable tree remains owned even after the bounded attempt.
            reported = False
            while not result['cleanup_confirmed']:
                if time.monotonic() >= end and not reported:
                    failed = True
                    reported = True
                    best_effort_report({**result, 'containment': 'incomplete_supervisor_retained'})
                try:
                    if synthetic_failure_gate is not None and not Path(synthetic_failure_gate).exists():
                        raise OSError('synthetic descendant observation failure')
                    # Killing only current direct children turns deeper
                    # descendants into adopted children in later iterations.
                    # Do not trust a numeric intermediate parent as authority.
                    for pid in children(os.getpid()):
                        result['kill_signals'] += signal_owned(os.getpid(), pid, signal.SIGKILL)
                    n, empty = reap()
                    result['reaped'] += n
                    if empty:
                        if failed:
                            result['containment_after_error'] = 'confirmed'
                        else:
                            result['cleanup_confirmed'] = True
                        break
                except BaseException as exc:
                    failed = True
                    result.setdefault('error_type', type(exc).__name__)
                time.sleep(.02 if time.monotonic() < end else .1)
            if failed:
                result['cleanup_confirmed'] = False
        for sig, handler in old_handlers.items():
            signal.signal(sig, handler)
    return result


class RetainableDirectory:
    def __init__(self, prefix):
        self.path = tempfile.mkdtemp(prefix=prefix)
        self.retained = False
        self.supervisor = None

    def __enter__(self):
        return self

    def __exit__(self, *_):
        if not self.retained and (self.supervisor is None or self.supervisor.poll() is not None):
            shutil.rmtree(self.path)


def launch_supervisor(command, **kwargs):
    fd = os.pidfd_open(os.getpid())
    try:
        return subprocess.Popen([*command[:2], '--controller-fd', str(fd), *command[2:]],
                                pass_fds=(fd,), **kwargs)
    finally:
        os.close(fd)


def self_test():
    if not hasattr(os, 'pidfd_open'):
        raise RuntimeError('pidfd support unavailable')
    with RetainableDirectory(prefix='agent-supervisor-check-') as fixture:
        directory = fixture.path
        marker = Path(directory) / 'pid'
        gate = Path(directory) / 'go'
        supervisor = launch_supervisor([sys.executable, __file__, '--cleanup-seconds', '5',
            '--exit-grace', '0', '--', sys.executable, __file__, '--synthetic-parent',
            str(marker), str(gate)], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        fixture.supervisor = supervisor
        fd = None
        try:
            end = time.monotonic() + 5
            while not marker.exists() and supervisor.poll() is None and time.monotonic() < end:
                time.sleep(.01)
            if not marker.exists():
                raise RuntimeError('synthetic descendant did not start')
            fd = os.pidfd_open(int(marker.read_text()))
            gate.touch()
            out, err = supervisor.communicate(timeout=8)
            if supervisor.returncode != 0:
                raise RuntimeError('synthetic supervisor did not confirm cleanup')
            evidence = json.loads(out)
            poll = select.poll()
            poll.register(fd, select.POLLIN)
            if not evidence['cleanup_confirmed'] or evidence['kill_signals'] < 1 or not poll.poll(1000):
                raise RuntimeError('synthetic detached descendant was not reaped')
            print(json.dumps({'passed': True, 'detached_descendant_exit': True,
                              'cleanup_confirmed': True, 'signals': evidence['kill_signals']}))
        finally:
            gate.touch()
            if supervisor.poll() is None:
                supervisor.terminate()
                try:
                    supervisor.wait(timeout=7)
                except subprocess.TimeoutExpired:
                    # Do not silently abandon a potentially live test tree.
                    fixture.retained = True
                    raise RuntimeError(f'supervisor did not complete containment; pid={supervisor.pid}; fixture={directory}')
            if fd is not None:
                os.close(fd)

    # Force /proc-style observation failures past the original cleanup bound.
    # Repeat with the controller's read end closed before the failure report.
    for close_output in (False, True):
        with RetainableDirectory(prefix='agent-supervisor-failure-') as fixture:
            directory = fixture.path
            marker = Path(directory) / 'pid'
            gate = Path(directory) / 'go'
            repair = Path(directory) / 'repair'
            supervisor = launch_supervisor([sys.executable, __file__, '--cleanup-seconds', '.3',
                '--exit-grace', '0', '--synthetic-failure-gate', str(repair), '--',
                sys.executable, __file__, '--synthetic-parent', str(marker), str(gate)],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            fixture.supervisor = supervisor
            fd = None
            try:
                end = time.monotonic() + 5
                while not marker.exists() and supervisor.poll() is None and time.monotonic() < end:
                    time.sleep(.01)
                if not marker.exists():
                    raise RuntimeError('synthetic failure descendant did not start')
                fd = os.pidfd_open(int(marker.read_text()))
                if close_output:
                    supervisor.stdout.close()
                gate.touch()
                time.sleep(.7)
                poll = select.poll()
                poll.register(fd, select.POLLIN)
                if supervisor.poll() is not None or poll.poll(0):
                    raise RuntimeError('supervisor released ownership on observation failure')
                repair.touch()
                supervisor.wait(timeout=5)
                if supervisor.returncode == 0 or not poll.poll(1000):
                    raise RuntimeError('failed observation was misreported or descendant survived')
                if not close_output:
                    records = [json.loads(line) for line in supervisor.stdout.read().splitlines()]
                    if not records or records[-1].get('containment_after_error') != 'confirmed' or records[-1]['cleanup_confirmed']:
                        raise RuntimeError('failure containment evidence missing')
                print(json.dumps({'observation_error_contained': True,
                                  'controller_output_closed': close_output}))
            finally:
                gate.touch()
                repair.touch()
                if supervisor.poll() is None:
                    supervisor.terminate()
                    try:
                        supervisor.wait(timeout=7)
                    except subprocess.TimeoutExpired:
                        fixture.retained = True
                        raise RuntimeError(f'failure test supervisor retained for containment; pid={supervisor.pid}; fixture={directory}')
                if fd is not None:
                    os.close(fd)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--cleanup-seconds', type=float, default=7)
    parser.add_argument('--exit-grace', type=float, default=5)
    parser.add_argument('--self-test', action='store_true')
    parser.add_argument('--synthetic-failure-gate', help=argparse.SUPPRESS)
    parser.add_argument('--controller-fd', type=int)
    parser.add_argument('--inherit-launch-authority', action='store_true', help=argparse.SUPPRESS)
    parser.add_argument('--synthetic-parent', nargs=2, metavar=('PID_FILE', 'GATE'))
    parser.add_argument('--synthetic-child', nargs=1, metavar='PID_FILE')
    parser.add_argument('command', nargs=argparse.REMAINDER)
    args = parser.parse_args()
    if args.synthetic_child:
        os.setsid()
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        Path(args.synthetic_child[0]).write_text(str(os.getpid()))
        while True:
            time.sleep(1)
    if args.synthetic_parent:
        subprocess.Popen([sys.executable, __file__, '--synthetic-child', args.synthetic_parent[0]],
                         stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        while not Path(args.synthetic_parent[1]).exists():
            time.sleep(.01)
        os._exit(23)
    if args.self_test:
        self_test()
        return 0
    command = args.command
    if command and command[0] == '--':
        command = command[1:]
    if args.controller_fd is None or not command or not 0 < args.cleanup_seconds <= 30 or not 0 <= args.exit_grace <= args.cleanup_seconds:
        parser.error('command and finite cleanup bounds required')
    result = supervise(command, args.cleanup_seconds, args.exit_grace, controller_fd=args.controller_fd,
                       synthetic_failure_gate=args.synthetic_failure_gate,
                       inherit_launch_authority=args.inherit_launch_authority)
    best_effort_report(result)
    return 0 if result['cleanup_confirmed'] else 1


if __name__ == '__main__':
    sys.exit(main())
