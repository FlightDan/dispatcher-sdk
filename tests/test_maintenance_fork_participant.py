"""Real-fork checks for shared maintenance participation ownership."""
import gc
import os
import select
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import dispatcher_sdk.maintenance as maintenance_module
from dispatcher_sdk.maintenance import MaintenanceBusyError, MaintenanceError, maintenance_lease, storage_participant


@unittest.skipUnless(os.name == 'posix' and hasattr(os, 'fork'), 'requires POSIX fork')
class ParticipantForkTests(unittest.TestCase):
    def test_fork_during_acquisition_rejects_child_without_unlocking_parent(self):
        for stage in ('open', 'acquire_before', 'acquire_after', 'validate', 'retirement'):
            with self.subTest(stage=stage), tempfile.TemporaryDirectory() as directory:
                path = Path(directory) / 'store'
                path.touch()
                child_pid = [-1]
                calls = [0]
                name = {'open': '_open_lock_file', 'acquire_before': '_acquire',
                    'acquire_after': '_acquire', 'validate': '_validate_lock_descriptor',
                    'retirement': '_assert_not_retired'}[stage]
                original = getattr(maintenance_module, name)
                def fork_at_boundary(*args, **kwargs):
                    calls[0] += 1
                    should_fork = stage != 'retirement' or calls[0] == 2
                    if should_fork and stage != 'acquire_after':
                        child_pid[0] = os.fork()
                    value = original(*args, **kwargs)
                    if should_fork and stage == 'acquire_after':
                        child_pid[0] = os.fork()
                    return value
                participant = storage_participant(path)
                with patch.object(maintenance_module, name, fork_at_boundary):
                    try:
                        participant.__enter__()
                    except MaintenanceError:
                        if child_pid[0] == 0:
                            os._exit(0)
                        raise
                    if child_pid[0] == 0:
                        os._exit(2)  # Child must never enter the body.
                try:
                    self.assertGreater(child_pid[0], 0)
                    _, status = os.waitpid(child_pid[0], 0)
                    self.assertEqual(os.waitstatus_to_exitcode(status), 0)
                    with self.assertRaises(MaintenanceBusyError):
                        with maintenance_lease(path, 'contender', 'test'):
                            pass
                finally:
                    participant.__exit__(None, None, None)
                with maintenance_lease(path, 'contender', 'test'):
                    pass

    def test_child_cleanup_never_unlocks_parent_and_closes_its_descriptor(self):
        for action in ('explicit', 'gc', 'close_failure'):
            with self.subTest(action=action), tempfile.TemporaryDirectory() as directory:
                path = Path(directory) / 'store'
                path.touch()
                participant = storage_participant(path)
                participant.__enter__()
                fd = participant.gen.gi_frame.f_locals['descriptor']
                child = os.fork()
                if child == 0:
                    try:
                        if action == 'gc':
                            del participant
                            gc.collect()
                        elif action == 'close_failure':
                            real_close = os.close
                            def fail_close(number):
                                if number == fd:
                                    raise OSError('injected child close failure')
                                return real_close(number)
                            with patch('dispatcher_sdk.maintenance.os.close', fail_close):
                                try:
                                    participant.__exit__(None, None, None)
                                except OSError as error:
                                    assert str(error) == 'injected child close failure'
                                else:
                                    raise AssertionError('close failure was hidden')
                            real_close(fd)
                        else:
                            participant.__exit__(None, None, None)
                        if action != 'close_failure':
                            try:
                                os.fstat(fd)
                            except OSError:
                                pass
                            else:
                                raise AssertionError('child descriptor still open')
                        # A new child-owned participant still has normal lifetime.
                        with storage_participant(path):
                            pass
                    except BaseException:
                        os._exit(1)
                    os._exit(0)
                try:
                    _, status = os.waitpid(child, 0)
                    self.assertEqual(os.waitstatus_to_exitcode(status), 0)
                    self.assertIsNotNone(participant.gen.gi_frame)
                    os.fstat(fd)
                    with self.assertRaises(MaintenanceBusyError):
                        with maintenance_lease(path, 'contender', 'test'):
                            pass
                finally:
                    participant.__exit__(None, None, None)
                with maintenance_lease(path, 'contender', 'test'):
                    pass

    def test_parent_close_failure_is_unknown_without_descriptor_retry(self):
        for after_close in (False, True):
            with self.subTest(after_close=after_close), tempfile.TemporaryDirectory() as directory:
                path = Path(directory) / 'store'
                path.touch()
                participant = storage_participant(path)
                participant.__enter__()
                fd = participant.gen.gi_frame.f_locals['descriptor']
                real_close = os.close
                calls = []
                def fail_close(number):
                    if number != fd:
                        return real_close(number)
                    calls.append(number)
                    if after_close:
                        real_close(number)
                    raise OSError('injected close failure')
                with patch.object(maintenance_module.os, 'close', fail_close):
                    with self.assertRaisesRegex(OSError, 'injected close failure') as raised:
                        participant.__exit__(None, None, None)
                self.assertTrue(raised.exception.storage_participation_close_unknown)
                self.assertEqual(calls, [fd])
                if after_close:
                    with self.assertRaises(OSError):
                        os.fstat(fd)
                else:
                    try:
                        with self.assertRaises(MaintenanceBusyError):
                            with maintenance_lease(path, 'contender', 'test'):
                                pass
                    finally:
                        # This injected failure is known to precede close;
                        # production cannot safely infer that or retry the fd.
                        real_close(fd)
                with maintenance_lease(path, 'contender', 'test'):
                    pass

    def test_parent_close_keeps_exclusion_until_child_closes_copy(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'store'
            path.touch()
            participant = storage_participant(path)
            participant.__enter__()
            ready_read, ready_write = os.pipe()
            release_read, release_write = os.pipe()
            child = os.fork()
            if child == 0:
                try:
                    os.close(ready_read)
                    os.close(release_write)
                    os.write(ready_write, b'r')
                    os.read(release_read, 1)
                    participant.__exit__(None, None, None)
                    os._exit(0)
                except BaseException:
                    os._exit(1)
            os.close(ready_write)
            os.close(release_read)
            try:
                self.assertTrue(select.select([ready_read], [], [], 5)[0])
                self.assertEqual(os.read(ready_read, 1), b'r')
                participant.__exit__(None, None, None)
                with self.assertRaises(MaintenanceBusyError):
                    with maintenance_lease(path, 'contender', 'test'):
                        pass
            finally:
                os.write(release_write, b'x')
                os.close(release_write)
                os.close(ready_read)
                _, status = os.waitpid(child, 0)
            self.assertEqual(os.waitstatus_to_exitcode(status), 0)
            with maintenance_lease(path, 'contender', 'test'):
                pass
