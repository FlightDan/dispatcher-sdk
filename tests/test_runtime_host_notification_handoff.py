"""Real-process checks for coordinator notification ownership failures."""

import os
import subprocess
import sys
import unittest


_CHILD = r'''
import sys, threading
from dispatcher_sdk.execution_kernel.host import RuntimeHost
from tests.test_host_stop_deadline_handoffs import _Runtime, _Bridge

mode = sys.argv[1]
runtime = _Runtime()
host = RuntimeHost(runtime, _Bridge(), worker_count=1)
original = (host._coordinator_start_resolved.wait if mode == "wait" else
            (host._coordinator_start_resolved.set if mode.startswith("start") else
             host._coordinator_entered.set))
marker = RuntimeError("notification failure")
def inject(*args, **kwargs):
    if mode == "wait":
        if threading.current_thread().name != "runtime-host-coordinator":
            return original(*args, **kwargs)
        wait_entered.set()
    if mode.endswith("after"):
        original(*args, **kwargs)
    raise marker
if mode == "wait":
    wait_entered = threading.Event()
    publish_start = host._coordinator_start_resolved.set
    def publish_after_wait():
        assert wait_entered.wait(3), "coordinator did not reach the injected wait"
        publish_start()
    host._coordinator_start_resolved.set = publish_after_wait
    host._coordinator_start_resolved.wait = inject
elif mode.startswith("start"):
    host._coordinator_start_resolved.set = inject
else:
    host._coordinator_entered.set = inject
try:
    host.start()
except RuntimeError as exc:
    assert exc is marker or mode == "wait", repr(exc)
owner = host._coordinator
assert owner is not None and owner.ident is not None
owner.join(3)
assert not owner.is_alive(), "exact coordinator did not exit"
assert runtime.closes == 1, runtime.closes
assert not runtime.worker_entered.is_set(), "work entered before notification outcome"
if mode in ("wait", "entry_before", "entry_after"):
    assert host._coordinator_error is marker
print("closed by exact coordinator", flush=True)
'''


class CoordinatorNotificationHandoffTests(unittest.TestCase):
    def test_work_interrupt_after_concurrent_stop_is_retained(self):
        child = r'''
import threading
from dispatcher_sdk.execution_kernel.host import RuntimeHost
from tests.test_host_stop_deadline_handoffs import _Runtime, _Bridge
r = _Runtime()
h = RuntimeHost(r, _Bridge(), worker_count=1, pump_interval=.01)
entered, release = threading.Event(), threading.Event()
marker = KeyboardInterrupt('work raced stop')
original = h._wait
def wait(*args, **kwargs):
    if not kwargs.get('allow_stopping') and not entered.is_set():
        entered.set()
        assert release.wait(3)
        raise marker
    return original(*args, **kwargs)
h._wait = wait
h.start()
assert entered.wait(2)
result = []
def stop():
    try: result.append(h.stop(timeout=3))
    except BaseException as exc: result.append(exc)
caller = threading.Thread(target=stop)
caller.start()
try:
    assert h._stop_event.wait(2)
finally:
    release.set()
    caller.join(4)
assert not caller.is_alive() and result == [marker], result
assert r.closes == 1 and r.stop_requests == 1
'''
        completed = subprocess.run([sys.executable, "-c", child], env=dict(os.environ),
                                   capture_output=True, text=True, timeout=8)
        self.assertEqual(completed.returncode, 0, completed.stdout + completed.stderr)

    def test_interrupt_at_drain_handoff_reaches_later_stop(self):
        child = r'''
import inspect, threading
from dispatcher_sdk.execution_kernel.host import RuntimeHost
from tests.test_host_stop_deadline_handoffs import _Runtime, _Bridge
r = _Runtime(block_worker=True)
h = RuntimeHost(r, _Bridge(), worker_count=1, pump_interval=.01)
lines, first = inspect.getsourcelines(RuntimeHost._run)
line = first + next(i for i, value in enumerate(lines) if value.strip() == 'shutdown_draining = True')
marker = KeyboardInterrupt('drain handoff')
fired = threading.Event()
def trace(frame, event, arg):
    if (event == 'line' and frame.f_code is RuntimeHost._run.__code__
            and frame.f_lineno == line and not fired.is_set()):
        fired.set()
        raise marker
    return trace
threading.settrace(trace)
try:
    h.start()
    assert r.worker_entered.wait(2)
    assert h.stop(timeout=.2) is False
    assert fired.is_set() and r.closes == 0
    r.worker_release.set()
    try: h.stop(timeout=3)
    except BaseException as exc: assert exc is marker
    else: raise AssertionError('drain handoff interrupt was hidden')
    assert r.closes == 1 and r.stop_requests == 1
finally:
    r.worker_release.set()
    if h._coordinator is not None: h._coordinator.join(4)
    threading.settrace(None)
'''
        completed = subprocess.run([sys.executable, "-c", child], env=dict(os.environ),
                                   capture_output=True, text=True, timeout=8)
        self.assertEqual(completed.returncode, 0, completed.stdout + completed.stderr)

    def test_drain_interrupt_waits_for_worker_and_reaches_stop_caller(self):
        child = r'''
import threading
from dispatcher_sdk.execution_kernel.host import RuntimeHost
from tests.test_host_stop_deadline_handoffs import _Runtime, _Bridge
for kind in (KeyboardInterrupt, SystemExit):
    r = _Runtime(block_worker=True)
    h = RuntimeHost(r, _Bridge(), worker_count=1, pump_interval=.01)
    marker = kind("drain interrupted")
    entered = threading.Event()
    original = h._wait
    def wait(*args, **kwargs):
        if kwargs.get('allow_stopping'):
            entered.set()
            raise marker
        return original(*args, **kwargs)
    h._wait = wait
    h.start()
    assert r.worker_entered.wait(2)
    result = []
    def stop():
        try: result.append(h.stop(timeout=3))
        except BaseException as exc: result.append(exc)
    caller = threading.Thread(target=stop)
    caller.start()
    try:
        assert entered.wait(2)
        assert r.closes == 0 and caller.is_alive()
    finally:
        r.worker_release.set()
        caller.join(4)
    assert not caller.is_alive() and result == [marker], result
    assert r.closes == 1 and r.stop_requests == 1
    assert h._coordinator_error is marker
'''
        completed = subprocess.run([sys.executable, "-c", child], env=dict(os.environ),
                                   capture_output=True, text=True, timeout=10)
        self.assertEqual(completed.returncode, 0, completed.stdout + completed.stderr)

    def test_notification_failures_cleanup_and_process_exit(self):
        env = dict(os.environ)
        for mode in ("start_before", "start_after", "wait", "entry_before", "entry_after"):
            with self.subTest(mode=mode):
                completed = subprocess.run([sys.executable, "-c", _CHILD, mode],
                                           env=env, capture_output=True, text=True,
                                           timeout=6)
                self.assertEqual(completed.returncode, 0, completed.stdout + completed.stderr)
                self.assertIn("closed by exact coordinator", completed.stdout)

    def test_after_signal_failure_cannot_dispatch_or_block_finite_stop(self):
        child = r'''
import threading, time
from dispatcher_sdk.execution_kernel.host import RuntimeHost
from tests.test_host_stop_deadline_handoffs import _Runtime, _Bridge
r = _Runtime(block_worker=True)
h = RuntimeHost(r, _Bridge(), worker_count=1)
gate, release = threading.Event(), threading.Event()
original = h._coordinator_start_resolved.set
failure = RuntimeError("after signal")
errors = []
def notify():
    original()
    gate.set()
    assert release.wait(3)
    raise failure
h._coordinator_start_resolved.set = notify
def start():
    try: h.start()
    except BaseException as exc: errors.append(exc)
starter = threading.Thread(target=start)
starter.start()
assert gate.wait(2)
assert not r.worker_entered.is_set()
began = time.monotonic()
assert h.stop(timeout=.1) is False
assert time.monotonic() - began < .5
assert not r.worker_entered.is_set()
release.set()
starter.join(3)
assert not starter.is_alive() and errors == [failure]
owner = h._coordinator
owner.join(3)
assert not owner.is_alive() and r.closes == 1
assert not r.worker_entered.is_set()
'''
        completed = subprocess.run([sys.executable, "-c", child], env=dict(os.environ),
                                   capture_output=True, text=True, timeout=7)
        self.assertEqual(completed.returncode, 0, completed.stdout + completed.stderr)

    def test_interrupted_fallback_keeps_owner_until_start_resolves(self):
        child = r'''
import threading, time
from dispatcher_sdk.execution_kernel.host import RuntimeHost
from tests.test_host_stop_deadline_handoffs import _Runtime, _Bridge
r = _Runtime()
h = RuntimeHost(r, _Bridge(), worker_count=1)
gated, release, interrupted = threading.Event(), threading.Event(), threading.Event()
ordinary, interrupt, third = RuntimeError("wait failed"), KeyboardInterrupt("sleep interrupted"), ValueError("second wait failed")
sleep_faults = []
orig_set, orig_sleep = h._coordinator_start_resolved.set, time.sleep
def notify():
    gated.set()
    assert release.wait(3)
    orig_set()
def fail_wait(*args, **kwargs):
    if threading.current_thread().name == "runtime-host-coordinator":
        raise ordinary
    return False
def sleep(delay):
    if threading.current_thread().name == "runtime-host-coordinator" and len(sleep_faults) < 2:
        failure = (interrupt, third)[len(sleep_faults)]
        sleep_faults.append(failure)
        if len(sleep_faults) == 2: interrupted.set()
        raise failure
    return orig_sleep(delay)
h._coordinator_start_resolved.set = notify
h._coordinator_start_resolved.wait = fail_wait
time.sleep = sleep
errors = []
def start():
    try: h.start()
    except BaseException as exc: errors.append(exc)
starter = threading.Thread(target=start)
starter.start()
assert gated.wait(2) and interrupted.wait(2)
assert h._coordinator.is_alive()
began = time.monotonic()
assert h.stop(timeout=.1) is False and time.monotonic() - began < .5
release.set()
starter.join(3)
assert not starter.is_alive()
owner = h._coordinator
owner.join(3)
assert not owner.is_alive() and r.closes == 1
assert h._coordinator_error is interrupt
assert h._coordinator_entry_failures == [ordinary, interrupt, third]
'''
        completed = subprocess.run([sys.executable, "-c", child], env=dict(os.environ),
                                   capture_output=True, text=True, timeout=7)
        self.assertEqual(completed.returncode, 0, completed.stdout + completed.stderr)

    def test_interrupt_after_entry_publication_runs_cleanup_once(self):
        child = r'''
import inspect, threading
from dispatcher_sdk.execution_kernel.host import RuntimeHost
from tests.test_host_stop_deadline_handoffs import _Runtime, _Bridge
r = _Runtime()
h = RuntimeHost(r, _Bridge(), worker_count=1)
lines, first = inspect.getsourcelines(RuntimeHost._coordinator_entry_impl)
line = first + max(i for i, value in enumerate(lines) if value.strip() == "if failure is None:")
marker = KeyboardInterrupt("entry handoff interrupted")
fired = threading.Event()
def trace(frame, event, arg):
    if (event == "line" and frame.f_code is RuntimeHost._coordinator_entry_impl.__code__
            and frame.f_lineno == line and not fired.is_set()):
        fired.set()
        raise marker
    return trace
threading.settrace(trace)
try:
    try: h.start()
    except RuntimeError: pass
    owner = h._coordinator
    owner.join(3)
    assert fired.is_set() and not owner.is_alive()
    assert h._coordinator_error is marker and r.closes == 1
finally:
    threading.settrace(None)
'''
        completed = subprocess.run([sys.executable, "-c", child], env=dict(os.environ),
                                   capture_output=True, text=True, timeout=7)
        self.assertEqual(completed.returncode, 0, completed.stdout + completed.stderr)

    def test_shutdown_notification_interrupt_does_not_abandon_active_worker(self):
        child = r'''
import sys, threading
from dispatcher_sdk.execution_kernel.host import RuntimeHost
from tests.test_host_stop_deadline_handoffs import _Runtime, _Bridge
r = _Runtime(block_worker=True)
h = RuntimeHost(r, _Bridge(), worker_count=1, pump_interval=.01)
h.start()
assert r.worker_entered.wait(2)
marker = KeyboardInterrupt("shutdown notification interrupted")
target = h._stop_event if sys.argv[1] in ("event", "event_fence") else h
name = "set" if sys.argv[1] in ("event", "event_fence") else "_begin_stop"
original = getattr(target, name)
def inject(*args, **kwargs):
    if threading.current_thread().name == "runtime-host-coordinator":
        raise marker
    return original(*args, **kwargs)
setattr(target, name, inject)
fence_marker = RuntimeError("failure fence interrupted")
if sys.argv[1] == "event_fence":
    def fail_fence(): raise fence_marker
    h._fail_locked = fail_fence
assert h.stop(timeout=.1) is False
assert r.closes == 0
r.worker_release.set()
h._coordinator.join(3)
assert not h._coordinator.is_alive() and r.closes == 1
if sys.argv[1] == "event_fence":
    assert h._root_commit_fenced and any(error is fence_marker for error in h._shutdown_errors)
try:
    h.stop(timeout=1)
except KeyboardInterrupt as exc:
    assert exc is marker
else:
    raise AssertionError("original interrupt was lost")
'''
        for mode in ("event", "begin", "event_fence"):
            with self.subTest(mode=mode):
                completed = subprocess.run([sys.executable, "-c", child, mode],
                                           env=dict(os.environ), capture_output=True,
                                           text=True, timeout=7)
                self.assertEqual(completed.returncode, 0, completed.stdout + completed.stderr)

    def test_failure_while_fencing_entry_waits_for_start_publication(self):
        child = r'''
import threading
from dispatcher_sdk.execution_kernel.host import RuntimeHost
from tests.test_host_stop_deadline_handoffs import _Runtime, _Bridge
r = _Runtime()
h = RuntimeHost(r, _Bridge(), worker_count=1)
gated, release, fenced = threading.Event(), threading.Event(), threading.Event()
first, second = RuntimeError("wait failed"), KeyboardInterrupt("stop signal failed")
original_start_set = h._coordinator_start_resolved.set
original_stop_set = h._stop_event.set
def start_set():
    gated.set()
    assert release.wait(3)
    original_start_set()
def fail_wait(*args, **kwargs):
    if threading.current_thread().name == "runtime-host-coordinator": raise first
    return False
def stop_set():
    if threading.current_thread().name == "runtime-host-coordinator" and not fenced.is_set():
        fenced.set()
        raise second
    original_stop_set()
h._coordinator_start_resolved.set = start_set
h._coordinator_start_resolved.wait = fail_wait
h._stop_event.set = stop_set
def start():
    try: h.start()
    except RuntimeError: pass
starter = threading.Thread(target=start)
starter.start()
assert gated.wait(2) and fenced.wait(2)
assert h._coordinator.is_alive() and r.closes == 0
assert h.stop(timeout=.1) is False
assert r.closes == 0
release.set()
starter.join(3)
h._coordinator.join(3)
assert not starter.is_alive() and not h._coordinator.is_alive()
assert r.closes == 1 and h._coordinator_error is second
assert second._runtime_host_diagnostic_peer is first
'''
        completed = subprocess.run([sys.executable, "-c", child], env=dict(os.environ),
                                   capture_output=True, text=True, timeout=7)
        self.assertEqual(completed.returncode, 0, completed.stdout + completed.stderr)

    def test_outer_entry_failure_waits_for_start_publication(self):
        child = r'''
import inspect, threading
from dispatcher_sdk.execution_kernel.host import RuntimeHost
from tests.test_host_stop_deadline_handoffs import _Runtime, _Bridge
r = _Runtime()
h = RuntimeHost(r, _Bridge(), worker_count=1)
gated, release, fired = threading.Event(), threading.Event(), threading.Event()
marker = KeyboardInterrupt("entry boundary interrupted")
original = h._coordinator_start_resolved.set
def notify():
    gated.set()
    assert release.wait(3)
    original()
h._coordinator_start_resolved.set = notify
lines, first = inspect.getsourcelines(RuntimeHost._coordinator_entry_impl)
line = first + next(i for i, value in enumerate(lines) if value.strip() == "failure = None")
def trace(frame, event, arg):
    if event == "line" and frame.f_code is RuntimeHost._coordinator_entry_impl.__code__ and frame.f_lineno == line:
        fired.set()
        raise marker
    return trace
threading.settrace(trace)
def start():
    try: h.start()
    except RuntimeError: pass
starter = threading.Thread(target=start)
try:
    starter.start()
    assert gated.wait(2) and fired.wait(2)
    assert h._coordinator.is_alive() and r.closes == 0
    assert h.stop(timeout=.1) is False and r.closes == 0
    release.set()
    starter.join(3)
    h._coordinator.join(3)
    assert not starter.is_alive() and not h._coordinator.is_alive()
    assert r.closes == 1 and h._coordinator_error is marker
finally:
    release.set()
    threading.settrace(None)
'''
        completed = subprocess.run([sys.executable, "-c", child], env=dict(os.environ),
                                   capture_output=True, text=True, timeout=7)
        self.assertEqual(completed.returncode, 0, completed.stdout + completed.stderr)

    def test_stop_request_notification_failure_still_revokes(self):
        child = r'''
import sys
from dispatcher_sdk.execution_kernel.host import RuntimeHost
from tests.test_host_stop_deadline_handoffs import _Runtime, _Bridge
r = _Runtime()
h = RuntimeHost(r, _Bridge(), worker_count=1)
original = h._runtime_stop_owner_entered.set
marker = RuntimeError("stop owner notification failed")
def inject():
    if sys.argv[1] == "after": original()
    raise marker
h._runtime_stop_owner_entered.set = inject
h.start()
try:
    h.stop(timeout=3)
except RuntimeError as exc:
    assert exc.__cause__ is marker
else:
    raise AssertionError("notification failure was hidden")
assert r.stop_requests == 1 and r.closes == 1
assert h._runtime_stop_completed and not h._runtime_stop_owner.is_alive()
'''
        for mode in ("before", "after"):
            with self.subTest(mode=mode):
                completed = subprocess.run([sys.executable, "-c", child, mode],
                                           env=dict(os.environ), capture_output=True,
                                           text=True, timeout=7)
                self.assertEqual(completed.returncode, 0, completed.stdout + completed.stderr)

    def test_stop_request_owner_exit_before_revocation_cannot_report_success(self):
        child = r'''
import inspect, threading
from dispatcher_sdk.execution_kernel.host import RuntimeHost
from tests.test_host_stop_deadline_handoffs import _Runtime, _Bridge
r = _Runtime()
lines, first = inspect.getsourcelines(RuntimeHost._runtime_stop_entry)
line = first + next(i for i, value in enumerate(lines) if value.strip() == "self._request_runtime_stop()")
marker = KeyboardInterrupt("stop handoff interrupted")
def trace(frame, event, arg):
    if event == "line" and frame.f_code is RuntimeHost._runtime_stop_entry.__code__ and frame.f_lineno == line:
        raise marker
    return trace
threading.settrace(trace)
h = RuntimeHost(r, _Bridge(), worker_count=1)
try:
    h.start()
    try:
        h.stop(timeout=3)
    except RuntimeError:
        pass
    else:
        raise AssertionError("unconfirmed stop reported success")
    h._coordinator.join(3)
    assert not h._coordinator.is_alive()
    assert r.stop_requests == 0 and r.closes == 0
    assert not h._runtime_stop_completed
finally:
    threading.settrace(None)
'''
        completed = subprocess.run([sys.executable, "-c", child], env=dict(os.environ),
                                   capture_output=True, text=True, timeout=7)
        self.assertEqual(completed.returncode, 0, completed.stdout + completed.stderr)

    def test_first_interrupt_survives_later_shutdown_interrupt(self):
        child = r'''
import threading
from dispatcher_sdk.execution_kernel.host import RuntimeHost
from tests.test_host_stop_deadline_handoffs import _Runtime, _Bridge
r = _Runtime()
h = RuntimeHost(r, _Bridge(), worker_count=1)
first, second = KeyboardInterrupt("entry"), SystemExit("shutdown")
def fail_entry(): raise first
original_begin = h._begin_stop
def begin(timeout, **kwargs):
    if threading.current_thread().name == "runtime-host-coordinator": raise second
    return original_begin(timeout, **kwargs)
h._coordinator_entered.set = fail_entry
h._begin_stop = begin
try: h.start()
except RuntimeError: pass
h._coordinator.join(3)
assert not h._coordinator.is_alive() and r.closes == 1
try: h.stop(timeout=1)
except BaseException as exc: assert exc is first
else: raise AssertionError("first interrupt was hidden")
assert h._coordinator_error is first
assert any(error is second for error in h._shutdown_errors)
'''
        completed = subprocess.run([sys.executable, "-c", child], env=dict(os.environ),
                                   capture_output=True, text=True, timeout=7)
        self.assertEqual(completed.returncode, 0, completed.stdout + completed.stderr)

    def test_fence_failure_during_entry_blocks_root_before_start_publishes(self):
        child = r'''
import threading
from dispatcher_sdk.execution_kernel.host import RuntimeHost
from tests.test_host_stop_deadline_handoffs import _Runtime, _Bridge
r = _Runtime()
h = RuntimeHost(r, _Bridge(), worker_count=1)
gated, release, failed = threading.Event(), threading.Event(), threading.Event()
waiting = threading.Event()
waiter_outcome = []
first_owner = h._begin_root_commit()
original_condition_wait = h._root_commit_condition.wait
def observed_wait(timeout=None):
    waiting.set()
    return original_condition_wait(timeout)
h._root_commit_condition.wait = observed_wait
def submit():
    try: h._begin_root_commit()
    except BaseException as exc: waiter_outcome.append(exc)
waiter = threading.Thread(target=submit, daemon=True)
waiter.start()
assert waiting.wait(2)
original_set = h._coordinator_start_resolved.set
def start_set():
    gated.set()
    assert release.wait(3)
    original_set()
def fail_wait(*args, **kwargs):
    if threading.current_thread().name == "runtime-host-coordinator": raise RuntimeError("entry wait")
    return False
def fail_fence():
    failed.set()
    raise RuntimeError("fence failed")
h._coordinator_start_resolved.set = start_set
h._coordinator_start_resolved.wait = fail_wait
h._fail_locked = fail_fence
def start():
    try: h.start()
    except BaseException: pass
starter = threading.Thread(target=start, daemon=True)
starter.start()
assert gated.wait(2) and failed.wait(2)
assert h._root_commit_fenced
waiter.join(1)
assert not waiter.is_alive() and len(waiter_outcome) == 1 and isinstance(waiter_outcome[0], RuntimeError)
try: h._begin_root_commit()
except RuntimeError: pass
else: raise AssertionError("root admitted after entry failure")
assert h.stop(timeout=.1) is False and r.closes == 0
h._ack_root_commit(first_owner)
h._end_root_commit(first_owner, complete=True)
release.set()
starter.join(3)
h._coordinator.join(3)
assert not starter.is_alive() and not h._coordinator.is_alive()
'''
        completed = subprocess.run([sys.executable, "-c", child], env=dict(os.environ),
                                   capture_output=True, text=True, timeout=7)
        self.assertEqual(completed.returncode, 0, completed.stdout + completed.stderr)

    def test_stop_report_retains_unresolved_signaled_start(self):
        child = r'''
import threading
from unittest.mock import patch
from dispatcher_sdk.execution_kernel.host import RuntimeHost
from tests.test_host_stop_deadline_handoffs import _Runtime, _Bridge
r = _Runtime()
h = RuntimeHost(r, _Bridge(), worker_count=1)
gated, release = threading.Event(), threading.Event()
original_set, original_start = h._coordinator_start_resolved.set, threading.Thread.start
def notify():
    original_set()
    gated.set()
    assert release.wait(3)
def start_thread(thread):
    if thread.name == "runtime-host-coordinator": raise RuntimeError("start failed")
    return original_start(thread)
h._coordinator_start_resolved.set = notify
def start():
    try: h.start()
    except RuntimeError: pass
with patch.object(threading.Thread, "start", start_thread):
    starter = threading.Thread(target=start)
    starter.start()
    assert gated.wait(2)
    assert h.stop(timeout=.1) is False
    assert h.stop_report.can_continue_waiting
    assert not h._coordinator_start_published and not h._coordinator.is_alive()
    release.set()
    starter.join(3)
assert not starter.is_alive()
original_start(h._coordinator)
h._coordinator.join(3)
assert not h._coordinator.is_alive() and r.closes == 1
'''
        completed = subprocess.run([sys.executable, "-c", child], env=dict(os.environ),
                                   capture_output=True, text=True, timeout=7)
        self.assertEqual(completed.returncode, 0, completed.stdout + completed.stderr)
