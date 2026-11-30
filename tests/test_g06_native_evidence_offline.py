"""Offline checks of the blocked G06 evidence predicates; no model or processes."""
import importlib.util
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import threading
import time
import select
import shutil
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch


PATH = Path(__file__).resolve().parents[1] / 'scripts' / 'verify_agent_groups_negatives_native.py'
spec = importlib.util.spec_from_file_location('g06_evidence_offline', PATH)
verifier = importlib.util.module_from_spec(spec)
spec.loader.exec_module(verifier)
receipt_spec = importlib.util.spec_from_file_location(
    'g06_receipt_helper_offline', PATH.with_name('verify_agent_commit_faults.py'))
receipt_helper = importlib.util.module_from_spec(receipt_spec)
receipt_spec.loader.exec_module(receipt_helper)


class EvidenceTests(unittest.TestCase):
    def setUp(self):
        self.a, self.b = 'a' * 32, 'b' * 32
        self.run = 'agent-run:' + 'c' * 32
        self.budget = {'seconds': 300, 'agent_calls': 5, 'model_turns': 24}
        self.rows = [{'invocation_id': self.a, 'run_id': self.run, 'created': 700, 'deadline': 1000,
                      'config': {'budget': dict(self.budget)}, 'command': {'execution_id': 'agent:' + self.a, 'deadline_at': 1000}},
                     {'invocation_id': self.b, 'run_id': self.run, 'created': 800, 'deadline': 1000,
                      'config': {'budget': dict(self.budget)}, 'command': None}]
        def record(owner, unit, spent=1):
            return {'run_id': self.run, 'owner': owner, 'unit': unit,
                    'allowance': self.budget[unit], 'deadline': 1000, 'spent': spent,
                    'reserved': 0, 'unknown_count': 0, 'admission_blocked': False}
        self.record = record
        self.usage = {u: record('agents', u) for u in ('agent_calls', 'model_turns')}
        self.invocation = SimpleNamespace(invocation_id=self.a,
                                          run=SimpleNamespace(run_id=self.run, usage=self.usage))
        self.app = SimpleNamespace(store=SimpleNamespace(get=lambda _: self.rows[0]),
            budget=SimpleNamespace(inspect=lambda run, owner, unit: record(owner, unit)))

    def budget_facts(self):
        return verifier.budget_evidence(self.app, self.invocation, self.rows,
                    accepted_usage=self.usage, declared_budget=self.budget)

    def test_declared_budget_mismatch_rejected_even_when_ledger_matches_runtime(self):
        self.assertTrue(self.budget_facts()['run_limits_match_frozen_root_budget'])
        self.rows[0]['config']['budget']['seconds'] = 299
        facts = self.budget_facts()
        self.assertFalse(facts['declared_root_budget_matches'])
        self.assertFalse(facts['run_limits_match_frozen_root_budget'])

    def test_worker_entry_fails_before_exec(self):
        with patch.object(verifier.os, 'execvp') as execute:
            with self.assertRaisesRegex(RuntimeError, 'worker supervision authority'):
                verifier._worker_exec([sys.executable, '-c', 'pass'])
        execute.assert_not_called()

    def test_missing_invalid_and_closed_launch_authority_fail_closed(self):
        variants = [{}, {'G06_SUPERVISOR_FD': 'x', 'G06_CONTROLLER_FD': '9'},
                    {'G06_SUPERVISOR_FD': '999999', 'G06_CONTROLLER_FD': '999998'}]
        for environment in variants:
            with self.subTest(environment=environment), patch.dict(os.environ, environment, clear=True):
                with self.assertRaisesRegex(RuntimeError, 'supervision authority'):
                    verifier._verify_launch_authority(preserve_for_exec=True)

    @unittest.skipUnless(sys.platform == 'linux' and hasattr(os, 'pidfd_open'), 'Linux pidfds required')
    def test_live_unrelated_and_closed_pidfds_fail_closed(self):
        own_fd, parent_fd = os.pidfd_open(os.getpid()), os.pidfd_open(os.getppid())
        try:
            environment = {'G06_SUPERVISOR_FD': str(own_fd), 'G06_CONTROLLER_FD': str(parent_fd)}
            with patch.dict(os.environ, environment, clear=True):
                with self.assertRaisesRegex(RuntimeError, 'supervision authority'):
                    verifier._verify_launch_authority()
                os.close(own_fd)
                own_fd = None
                with self.assertRaisesRegex(RuntimeError, 'supervision authority'):
                    verifier._verify_launch_authority()
        finally:
            if own_fd is not None:
                os.close(own_fd)
            os.close(parent_fd)

    @unittest.skipUnless(sys.platform == 'linux' and hasattr(os, 'pidfd_open') and
                         hasattr(signal, 'pidfd_send_signal'), 'Linux pidfds required')
    def test_nested_launch_authority_survives_worker_exec(self):
        supervisor = PATH.with_name('agent_fault_supervisor.py')
        with tempfile.TemporaryDirectory() as directory:
            directory = Path(directory)
            script, marker = directory / 'synthetic.py', directory / 'evidence'
            script.write_text('''import importlib.util, os, subprocess, sys
def load(name,path):
    spec=importlib.util.spec_from_file_location(name,path); m=importlib.util.module_from_spec(spec); spec.loader.exec_module(m); return m
v=load("verifier",sys.argv[1]); phase=sys.argv[3]
v._verify_launch_authority(preserve_for_exec=(phase == "worker"))
if phase == "controller":
    s=load("supervisor",sys.argv[2])
    p=s.launch_supervisor([sys.executable,sys.argv[2],"--inherit-launch-authority","--cleanup-seconds","5","--exit-grace","2","--",sys.executable,"-I",__file__,sys.argv[1],sys.argv[2],"worker",sys.argv[4]],stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,text=True)
    out,_=p.communicate(timeout=8)
    import json
    r=json.loads(out); sys.exit(0 if p.returncode == 0 and r.get("cleanup_confirmed") is True and r.get("root_exit") == 0 else 1)
if phase == "worker":
    v._worker_exec([sys.executable,"-I",__file__,sys.argv[1],sys.argv[2],"after-exec",sys.argv[4]])
    raise SystemExit(98)
open(sys.argv[4],"w").write("verified")
''')
            outcome = verifier.supervise_controller(
                [sys.executable, '-I', str(script), str(PATH), str(supervisor), 'controller', str(marker)],
                timeout=10, supervisor_path=supervisor)
            self.assertEqual(outcome['status'], 'passed')
            self.assertTrue(outcome['cleanup_confirmed'])
            self.assertEqual(marker.read_text(), 'verified')

    def test_supervisor_deadlines_must_be_finite_positive_numbers(self):
        for value in (float('nan'), float('inf'), -float('inf'), True, 0, -1, 10**1000):
            for name in ('timeout', 'containment_timeout'):
                with self.subTest(value=str(value)[:20], name=name):
                    options = {'timeout': 1, 'containment_timeout': 1, name: value}
                    with patch.object(verifier.os, 'pidfd_open', create=True) as open_pidfd:
                        with self.assertRaises(ValueError):
                            verifier.supervise(['worker'], **options)
                    open_pidfd.assert_not_called()

    def test_empty_commands_are_rejected_before_launch(self):
        with patch.object(verifier.os, 'pidfd_open', create=True) as open_pidfd:
            for function in (verifier.supervise, verifier.supervise_controller):
                with self.assertRaises(ValueError):
                    function([], timeout=1)
            open_pidfd.assert_not_called()

    def test_case_deadlines_are_unchanged(self):
        self.assertEqual(verifier._CASE_TIMEOUTS, {'ambiguous_reference': 650,
                         'missing_reference': 350, 'group_required_output': 650})

    def test_containment_retains_first_interrupt_and_still_reads_evidence(self):
        interrupt = KeyboardInterrupt('during termination')
        second = SystemExit('during communicate')
        result = '{"cleanup_confirmed":true,"root_exit":0,"kill_signals":0,"interrupted":false}'
        process = SimpleNamespace(poll=lambda: None, terminate=lambda: (_ for _ in ()).throw(interrupt),
                                  returncode=0)
        calls = []
        def communicate(*, timeout):
            calls.append(timeout)
            if len(calls) == 1:
                raise second
            return result, None
        process.communicate = communicate
        record, errors = verifier._contain_owned(process, 1)
        self.assertEqual(errors, (interrupt, second))
        self.assertTrue(record['cleanup_confirmed'])
        self.assertEqual(len(calls), 2)

    def test_failure_priority_preserves_exact_interrupt(self):
        first, second = RuntimeError('first'), KeyboardInterrupt('second')
        self.assertIs(verifier._choose_failure(first, second), second)
        self.assertEqual(second.supervisor_secondary_errors, (first,))
        third = SystemExit('third')
        self.assertIs(verifier._choose_failure(second, third), second)
        self.assertEqual(second.supervisor_secondary_errors, (first, third))

    def test_containment_preserves_ordinary_errors(self):
        failures = [OSError('poll'), RuntimeError('terminate'), ValueError('communicate')]
        process = SimpleNamespace(
            poll=lambda: (_ for _ in ()).throw(failures[0]),
            terminate=lambda: (_ for _ in ()).throw(failures[1]),
            communicate=lambda **_: (_ for _ in ()).throw(failures[2]))
        record, errors = verifier._contain_owned(process, 1)
        self.assertIsNone(record)
        self.assertEqual(errors, (failures[0], failures[1], failures[2], failures[2]))
        primary = RuntimeError('primary')
        primary.supervisor_containment_errors = errors
        self.assertEqual(verifier.safe_exception(primary)['supervisor_containment_error_types'],
                         ['OSError', 'RuntimeError', 'ValueError', 'ValueError'])

    def test_supervisor_kill_count_must_be_exact_integer(self):
        for value in (False, 0.0, '0', None):
            with self.subTest(value=value):
                output = verifier.json.dumps({'cleanup_confirmed': True, 'root_exit': 0,
                                               'kill_signals': value, 'interrupted': False})
                self.assertIsNone(verifier.validated_record(0, output))

    def test_fd_close_failure_is_reported_without_retry(self):
        failure = KeyboardInterrupt('close handoff')
        close = Mock(side_effect=failure)
        with patch.object(verifier, 'os', SimpleNamespace(close=close)):
            with self.assertRaises(KeyboardInterrupt) as caught:
                verifier._close_controller_fd(42)
        self.assertIs(caught.exception, failure)
        self.assertTrue(failure.supervisor_fd_cleanup_unknown)
        close.assert_called_once_with(42)
        self.assertEqual(verifier.safe_exception(failure)['controller_fd_cleanup'], 'unknown')

    def test_timeout_cleanup_interrupt_reaches_caller(self):
        interrupt = KeyboardInterrupt('containment')
        created = []
        class Process(subprocess.Popen):
            def __init__(self, *args, **kwargs):
                self._child_created = False
                self.pid = 123
                self.communicate = lambda **_: (_ for _ in ()).throw(subprocess.TimeoutExpired('worker', 1))
                created.append(self)
        try:
            with patch.object(verifier, 'subprocess', Popen=Process, TimeoutExpired=subprocess.TimeoutExpired), \
                 patch.object(verifier, 'os', getpid=os.getpid, pidfd_open=Mock(return_value=42)), \
                 patch.object(verifier, '_contain_owned', return_value=(None, (interrupt,))):
                with self.assertRaises(KeyboardInterrupt) as caught:
                    verifier.supervise(['worker'], timeout=1)
            self.assertIs(caught.exception, interrupt)
            self.assertIn(created[0], verifier._SUPERVISOR_OWNERS)
        finally:
            for process in created:
                if process in verifier._SUPERVISOR_OWNERS:
                    verifier._SUPERVISOR_OWNERS.remove(process)

    def test_final_fd_close_interrupt_promoted_and_original_preserved(self):
        primary, close_error = RuntimeError('construction'), KeyboardInterrupt('close')
        created = []
        class Process(subprocess.Popen):
            def __init__(self, *args, **kwargs):
                self._child_created = False
                created.append(self)
                raise primary
        close = Mock(side_effect=close_error)
        try:
            with patch.object(verifier, 'os', getpid=os.getpid, pidfd_open=Mock(return_value=42), close=close), \
                 patch.object(verifier, 'subprocess', Popen=Process), \
                 patch.object(verifier, '_contain_owned', return_value=(None, ())):
                with self.assertRaises(KeyboardInterrupt) as caught:
                    verifier.supervise(['worker'], timeout=1)
            self.assertIs(caught.exception, close_error)
            self.assertEqual(close_error.supervisor_secondary_errors, (primary,))
            self.assertTrue(close_error.supervisor_fd_cleanup_unknown)
            close.assert_called_once_with(42)
        finally:
            for process in created:
                if process in verifier._SUPERVISOR_OWNERS:
                    verifier._SUPERVISOR_OWNERS.remove(process)

    @unittest.skipUnless(sys.platform == 'linux' and hasattr(os, 'pidfd_open') and
                         hasattr(signal, 'pidfd_send_signal'), 'Linux pidfds required')
    def test_real_supervisor_authorizes_worker_exec(self):
        outcome = verifier.supervise([sys.executable, '-c', 'pass'], timeout=5,
            supervisor_path=PATH.with_name('agent_fault_supervisor.py'))
        self.assertEqual(outcome['status'], 'passed')
        self.assertIsNone(outcome['failure'])
        self.assertTrue(outcome['cleanup_confirmed'])
        self.assertEqual(outcome['root_exit'], 0)

    @unittest.skipUnless(sys.platform == 'linux' and hasattr(os, 'pidfd_open') and
                         hasattr(signal, 'pidfd_send_signal'), 'Linux pidfds required')
    def test_real_controller_mode_remains_blocked_under_outer_supervisor(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / 'evidence'
            outcome = verifier.supervise_controller(
                [sys.executable, '-I', str(PATH), '--internal-controller', '--output', str(output)],
                timeout=5, supervisor_path=PATH.with_name('agent_fault_supervisor.py'))
            self.assertEqual(outcome['status'], 'failed')
            self.assertTrue(outcome['cleanup_confirmed'])
            self.assertFalse(output.exists())

    @unittest.skipUnless(sys.platform == 'linux' and hasattr(os, 'pidfd_open') and
                         hasattr(signal, 'pidfd_send_signal'), 'Linux pidfds required')
    def test_actual_outer_entry_cannot_bypass_controller_gate(self):
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            root = base / 'candidate'
            scripts = root / 'source/scripts'
            scripts.mkdir(parents=True)
            shutil.copyfile(PATH.with_name('agent_fault_supervisor.py'), scripts / 'agent_fault_supervisor.py')
            interpreter = root / 'venv/bin/python'
            interpreter.parent.mkdir(parents=True)
            interpreter.symlink_to(sys.executable)
            output = base / 'evidence'
            outcome = verifier.run_supervised_controller(candidate_label='candidate', candidate_root=root,
                install_root=root / 'venv', wheel=root / 'sdk.whl', expected_version='0.8',
                output=output, opencode='opencode', model='test', total_timeout=5)
            self.assertEqual(outcome['status'], 'failed')
            self.assertTrue(outcome['outer_supervision']['cleanup_confirmed'])
            self.assertEqual(json.loads((output / 'report.json').read_text())['status'], 'failed')
            self.assertEqual(json.loads(output.with_name('evidence.final-report.json').read_text())['status'], 'failed')

    @unittest.skipUnless(sys.platform == 'linux' and hasattr(os, 'pidfd_open') and
                         hasattr(signal, 'pidfd_send_signal'), 'Linux pidfds required')
    def test_outer_supervisor_normal_and_abrupt_controller(self):
        supervisor = PATH.with_name('agent_fault_supervisor.py')
        normal = verifier.supervise_controller([sys.executable, '-c', 'pass'], timeout=8,
                                                supervisor_path=supervisor)
        self.assertEqual(normal['status'], 'passed')
        self.assertTrue(normal['cleanup_confirmed'])
        noisy = ("import os,subprocess,sys; os.write(1,b'controller noise\\n'); "
                 "subprocess.Popen([sys.executable,'-c',\"import os,time; os.write(1,b'child noise\\\\n'); time.sleep(.1)\"])" )
        noisy_outcome = verifier.supervise_controller([sys.executable, '-c', noisy], timeout=8,
                                                       supervisor_path=supervisor)
        self.assertEqual(noisy_outcome['status'], 'passed')
        self.assertTrue(noisy_outcome['cleanup_confirmed'])
        with tempfile.TemporaryDirectory() as directory:
            marker = Path(directory) / 'pid'
            gate = Path(directory) / 'go'
            outcomes = []
            errors = []
            def run():
                try:
                    outcomes.append(verifier.supervise_controller(
                        [sys.executable, str(supervisor), '--synthetic-parent', str(marker), str(gate)],
                        timeout=12, supervisor_path=supervisor))
                except BaseException as error:
                    errors.append(error)
            thread = threading.Thread(target=run)
            thread.start()
            fd = None
            try:
                end = time.monotonic() + 5
                while not marker.exists() and thread.is_alive() and time.monotonic() < end:
                    time.sleep(.01)
                self.assertTrue(marker.exists(), 'synthetic descendant did not start')
                fd = os.pidfd_open(int(marker.read_text()))
                gate.touch()
                thread.join(15)
                self.assertFalse(thread.is_alive())
                self.assertFalse(errors)
                self.assertEqual(outcomes[0]['status'], 'incomplete_cleanup')
                self.assertFalse(outcomes[0]['cleanup_confirmed'])
                poller = select.poll()
                poller.register(fd, select.POLLIN)
                self.assertTrue(poller.poll(1000), 'synthetic descendant survived')
            finally:
                gate.touch()
                thread.join(15)
                if fd is not None:
                    os.close(fd)

    @unittest.skipUnless(sys.platform == 'linux' and hasattr(os, 'pidfd_open') and
                         hasattr(signal, 'pidfd_send_signal'), 'Linux pidfds required')
    def test_outer_controller_and_case_supervisor_process_hierarchy(self):
        supervisor = PATH.with_name('agent_fault_supervisor.py')
        with tempfile.TemporaryDirectory() as directory:
            directory = Path(directory)
            marker, gate = directory / 'identity', directory / 'go'
            controller = directory / 'controller.py'
            controller.write_text('''import importlib.util, json, os, subprocess, sys
spec=importlib.util.spec_from_file_location("supervisor", sys.argv[1])
s=importlib.util.module_from_spec(spec); spec.loader.exec_module(s)
worker="import json,os,pathlib,sys,time; pathlib.Path(sys.argv[1]).write_text(json.dumps([os.getpid(),os.getppid(),int(sys.argv[3])])); exec(\\"while not pathlib.Path(sys.argv[2]).exists(): time.sleep(.01)\\")"
proc=s.launch_supervisor([sys.executable,sys.argv[1],"--cleanup-seconds","5","--exit-grace","2","--",sys.executable,"-c",worker,sys.argv[2],sys.argv[3],str(os.getpid())], stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,text=True)
out,_=proc.communicate(timeout=8)
record=json.loads(out)
sys.exit(0 if proc.returncode==0 and record.get("cleanup_confirmed") is True and record.get("root_exit")==0 else 1)
''')
            outcomes, errors = [], []
            def run():
                try:
                    outcomes.append(verifier.supervise_controller(
                        [sys.executable, str(controller), str(supervisor), str(marker), str(gate)],
                        timeout=12, supervisor_path=supervisor))
                except BaseException as error:
                    errors.append(error)
            thread = threading.Thread(target=run)
            thread.start()
            try:
                end = time.monotonic() + 5
                while not marker.exists() and thread.is_alive() and time.monotonic() < end:
                    time.sleep(.01)
                self.assertTrue(marker.exists(), 'synthetic case worker did not start')
                worker, inner, owner = json.loads(marker.read_text())
                def parent(pid):
                    for line in Path('/proc', str(pid), 'status').read_text().splitlines():
                        if line.startswith('PPid:'):
                            return int(line.split(':', 1)[1])
                    raise AssertionError('parent identity missing')
                self.assertEqual(parent(worker), inner)
                self.assertEqual(parent(inner), owner)
                outer = parent(owner)
                self.assertEqual(parent(outer), os.getpid())
                gate.touch()
                thread.join(15)
                self.assertFalse(thread.is_alive())
                self.assertFalse(errors)
                self.assertEqual(outcomes[0]['status'], 'passed')
                self.assertEqual(outcomes[0]['supervisor_pid'], outer)
            finally:
                gate.touch()
                thread.join(15)

    def test_outer_publication_binds_identity_and_rejects_conflicts(self):
        with tempfile.TemporaryDirectory() as directory:
            directory = str(Path(directory).resolve())
            root = Path(directory) / 'candidate-test'
            install, wheel = root / 'venv', root / 'sdk.whl'
            (root / 'source/scripts').mkdir(parents=True)
            shutil.copyfile(PATH.with_name('agent_fault_supervisor.py'), root / 'source/scripts/agent_fault_supervisor.py')
            def fixture(output):
                return dict(candidate_label='candidate-test', candidate_root=root, install_root=install,
                            wheel=wheel, expected_version='0.8', output=output,
                            opencode='opencode', model='test', total_timeout=20)
            names = ('ambiguous_reference', 'missing_reference', 'group_required_output')
            def mock_controller(command, **kwargs):
                output = Path(command[command.index('--output') + 1])
                self.assertEqual(command[:3], [str(install / 'bin/python'), '-I', str(PATH)])
                self.assertFalse(output.exists())
                output.mkdir()
                requested = [command[i + 1] for i, value in enumerate(command) if value == '--case']
                self.assertTrue(requested)
                report = {'status': 'provisional', 'provisional_status': 'passed',
                    'candidate': {'label': 'candidate-test', 'root': str(root),
                        'expected_install_root': str(install), 'expected_version': '0.8',
                        'frozen_verifier': str(root / 'source/scripts/verify_agent_control.py'),
                        'parity': {'product_parity': True, 'comparison_wheel': str(wheel), 'product_file_count': 1,
                                   'distribution_root': str(install / 'lib')}},
                    'environment': {'actual_interpreter': str(install / 'bin/python'),
                        'actual_sys_prefix': str(install), 'actual_version': '0.8',
                        'candidate_label': 'candidate-test', 'candidate_root': str(root),
                        'expected_install_root': str(install), 'expected_version': '0.8',
                        'actual_module': str(install / 'lib/dispatcher_sdk/__init__.py'),
                        'actual_distribution_root': str(install / 'lib'),
                        'matches_candidate_install_root': True, 'matches_expected_version': True},
                    'cases': {n: {'status': 'passed', 'supervision': {'status': 'passed',
                              'cleanup_confirmed': True}} for n in requested}}
                if output.name == 'mismatch':
                    report['candidate']['parity']['comparison_wheel'] = '/other.whl'
                (output / 'report.json').write_text(json.dumps(report))
                if output.name == 'occupied-stage':
                    (output / '.final-report.pending').write_text('preexisting')
                self.assertFalse(output.with_name(output.name + '.final-report.json').exists())
                return {'status': 'passed', 'cleanup_confirmed': True}
            with patch.object(verifier, 'supervise_controller', side_effect=mock_controller):
                good = Path(directory) / 'good'
                self.assertEqual(verifier.run_supervised_controller(**fixture(good))['status'], 'passed')
                final = json.loads(good.with_name('good.final-report.json').read_text())
                self.assertEqual(final['status'], 'passed')
                (good / 'report.json').write_text('{}')
                final = json.loads(good.with_name('good.final-report.json').read_text())
                self.assertEqual(final['validated_controller']['candidate']['parity']['comparison_wheel'], str(wheel))
                self.assertEqual(set(final['validated_controller']['cases']), set(names))
                selected = Path(directory) / 'selected'
                result = verifier.run_supervised_controller(**fixture(selected),
                    selected_cases=['missing_reference', 'group_required_output'])
                self.assertEqual(result['status'], 'passed')
                self.assertEqual(result['requested_cases'], ['missing_reference', 'group_required_output'])
                self.assertEqual(set(result['validated_controller']['cases']),
                                 {'missing_reference', 'group_required_output'})
                for invalid in ([], ['missing_reference', 'missing_reference'], ['unknown']):
                    with self.assertRaises(ValueError):
                        verifier.run_supervised_controller(**fixture(Path(directory) / 'invalid'),
                                                          selected_cases=invalid)
                mismatch = Path(directory) / 'mismatch'
                self.assertEqual(verifier.run_supervised_controller(**fixture(mismatch))['status'], 'failed')
                with self.assertRaises(ValueError):
                    verifier.run_supervised_controller(**fixture(good))
                reserved = Path(directory) / 'reserved'
                (Path(directory) / '.reserved.g06-owner').touch()
                with self.assertRaises(FileExistsError):
                    verifier.run_supervised_controller(**fixture(reserved))
                existing = Path(directory) / 'existing'
                existing_final = existing.with_name('existing.final-report.json')
                existing_final.write_text('previous')
                with self.assertRaises(ValueError):
                    verifier.run_supervised_controller(**fixture(existing))
                self.assertEqual(existing_final.read_text(), 'previous')
                interrupted = Path(directory) / 'interrupted'
                with patch.object(verifier.os, 'link', side_effect=KeyboardInterrupt):
                    with self.assertRaises(KeyboardInterrupt) as interrupted_error:
                        verifier.run_supervised_controller(**fixture(interrupted))
                self.assertEqual(interrupted_error.exception.final_publication, 'not_published')
                self.assertEqual(interrupted_error.exception.final_temporary_cleanup, 'confirmed_absent')
                self.assertFalse(interrupted.with_name('interrupted.final-report.json').exists())
                with self.assertRaises(ValueError):
                    verifier.run_supervised_controller(**fixture(interrupted))
                post_link = Path(directory) / 'post-link'
                real_link = os.link
                def link_then_interrupt(*args):
                    real_link(*args)
                    raise KeyboardInterrupt()
                with patch.object(verifier.os, 'link', side_effect=link_then_interrupt):
                    with self.assertRaises(KeyboardInterrupt) as published_error:
                        verifier.run_supervised_controller(**fixture(post_link))
                self.assertEqual(published_error.exception.final_publication, 'confirmed_exact_bytes')
                self.assertEqual(published_error.exception.final_temporary_cleanup, 'confirmed_absent')
                self.assertEqual(json.loads(post_link.with_name('post-link.final-report.json').read_text())['status'], 'passed')
                staged = Path(directory) / 'staged'
                original_open = Path.open
                class InterruptedWriter:
                    def __init__(self, file): self.file = file
                    def __enter__(self): return self
                    def __exit__(self, *args): self.file.close()
                    def write(self, data): raise KeyboardInterrupt()
                def interrupt_write(path, *args, **kwargs):
                    file = original_open(path, *args, **kwargs)
                    return InterruptedWriter(file) if path.name == '.final-report.pending' else file
                with patch.object(Path, 'open', interrupt_write):
                    with self.assertRaises(KeyboardInterrupt) as staging_error:
                        verifier.run_supervised_controller(**fixture(staged))
                self.assertEqual(staging_error.exception.final_publication, 'not_attempted')
                self.assertEqual(staging_error.exception.final_temporary_cleanup, 'confirmed_absent')
                self.assertEqual(staging_error.exception.final_staging_descriptor_cleanup, 'unknown')
                self.assertFalse(staged.with_name('staged.final-report.json').exists())
                occupied = Path(directory) / 'occupied-stage'
                with self.assertRaises(FileExistsError) as occupied_error:
                    verifier.run_supervised_controller(**fixture(occupied))
                self.assertEqual(occupied_error.exception.final_temporary_cleanup, 'unknown')
                self.assertEqual((occupied / '.final-report.pending').read_text(), 'preexisting')
                late = Path(directory) / 'late'
                with patch.object(verifier.time, 'monotonic', side_effect=[0, 0, 21, 21]):
                    late_result = verifier.run_supervised_controller(**fixture(late))
                self.assertEqual(late_result['status'], 'failed')
                self.assertTrue(late_result['deadline_expired_before_publication'])
            with self.assertRaises(TypeError):
                verifier.run_supervised_controller(['arbitrary', '-c', 'fabricate'])

    def test_unconfirmed_outer_cleanup_cannot_publish_success(self):
        with tempfile.TemporaryDirectory() as directory:
            root, output = Path(directory) / 'candidate', Path(directory) / 'fresh'
            (root / 'source/scripts').mkdir(parents=True)
            shutil.copyfile(PATH.with_name('agent_fault_supervisor.py'), root / 'source/scripts/agent_fault_supervisor.py')
            def incomplete(*args, **kwargs):
                output.mkdir()
                return {'status': 'incomplete_cleanup', 'cleanup_confirmed': False}
            with patch.object(verifier, 'supervise_controller', side_effect=incomplete):
                result = verifier.run_supervised_controller(candidate_label='candidate', candidate_root=root,
                    install_root=root / 'venv', wheel=root / 'sdk.whl', expected_version='0.8',
                    output=output, opencode='opencode', model='test', total_timeout=20)
            self.assertEqual(result['status'], 'failed')
            self.assertEqual(json.loads(output.with_name('fresh.final-report.json').read_text())['status'], 'failed')

    def test_old_or_missing_candidate_supervisor_fails_before_launch(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / 'candidate'
            selected = root / 'source/scripts/agent_fault_supervisor.py'
            with self.assertRaises(RuntimeError):
                verifier._selected_supervisor(root)
            selected.parent.mkdir(parents=True)
            selected.write_text('old supervisor')
            with self.assertRaises(RuntimeError):
                verifier._selected_supervisor(root)
            shutil.copyfile(PATH.with_name('agent_fault_supervisor.py'), selected)
            self.assertEqual(verifier._selected_supervisor(root), selected)

    @unittest.skipUnless(sys.platform == 'linux' and hasattr(os, 'pidfd_open') and
                         hasattr(signal, 'pidfd_send_signal'), 'Linux pidfds required')
    def test_process_constructor_interrupt_retains_exact_handle(self):
        original = subprocess.Popen.__init__
        failure = KeyboardInterrupt('controlled constructor handoff')
        created = []
        def interrupted(process, *args, **kwargs):
            original(process, *args, **kwargs)
            created.append(process)
            raise failure
        try:
            with patch.object(subprocess.Popen, '__init__', interrupted):
                with self.assertRaises(KeyboardInterrupt) as caught:
                    verifier.supervise([sys.executable, '-c', 'pass'], timeout=5,
                        containment_timeout=5,
                        supervisor_path=PATH.with_name('agent_fault_supervisor.py'))
            self.assertIs(caught.exception, failure)
            self.assertEqual(len(created), 1)
            self.assertIs(verifier._SUPERVISOR_OWNERS[-1], created[0])
            self.assertEqual(failure.supervisor_diagnostic['supervisor_pid'], created[0].pid)
            self.assertFalse(failure.supervisor_diagnostic['cleanup_confirmed'])
            self.assertIsNotNone(created[0].poll())
        finally:
            for process in created:
                if process.poll() is not None and process in verifier._SUPERVISOR_OWNERS:
                    verifier._SUPERVISOR_OWNERS.remove(process)

    def test_model_turns_required_for_each_inclusive_subtree(self):
        facts = self.budget_facts()
        self.assertTrue(verifier.subtree_ledgers_have_positive_model_turns(facts, [self.a, self.b]))
        facts['final_invocation_subtree_usage_and_limits'][self.b]['model_turns']['spent'] = 0
        self.assertFalse(verifier.subtree_ledgers_have_positive_model_turns(facts, [self.a, self.b]))
        self.assertFalse(verifier.subtree_ledgers_have_positive_model_turns(facts, [self.a, self.a]))
        self.assertFalse(verifier.subtree_ledgers_have_positive_model_turns(facts, []))

    def test_positive_inclusive_ledger_does_not_establish_provider_response(self):
        facts = self.budget_facts()
        self.assertTrue(verifier.subtree_ledgers_have_positive_model_turns(facts, [self.a, self.b]))
        response = verifier.provider_response_evidence()
        self.assertFalse(response['available'])
        self.assertFalse(response['all_entered_operations_have_model_response'])
        self.assertEqual(response['reason'], 'per_operation_provider_response_observer_unavailable')

    def native_facts(self, *, extra=False, command=True, receipt_field=None,
                     deadline_at=1000, op_count=1, duplicate_rows=False, duplicate_entries=False):
        identity = {'invocation_id': self.a, 'deadline': 1000, 'execution_id': 'agent:' + self.a,
                    'lease_id': 'lease', 'attempt': 1, 'fence': 2,
                    'effect_id': 'runtime:' + self.a, 'operation_id': 'op'}
        receipt = dict(identity, tree_cleanup='confirmed')
        if receipt_field:
            receipt[receipt_field] = 'wrong'
        operation = dict(identity, state='cleaned', receipt=receipt)
        ops = {self.a: [operation] * op_count, self.b: [operation] if extra else []}
        effect = dict(identity, state='committed')
        kernel = {k: identity[k] for k in ('execution_id', 'attempt', 'fence')}
        helper = SimpleNamespace(operations=lambda app, i: ops[i], effect_facts=lambda app, i: effect,
                                 kernel_facts=lambda app, i: kernel,
                                 exact_cleaned=receipt_helper.exact_cleaned)
        loader = SimpleNamespace(exec_module=lambda module: None)
        fake_spec = SimpleNamespace(loader=loader)
        self.rows[0]['command'] = {'execution_id': 'agent:' + self.a if command else 'wrong'}
        if deadline_at != 'missing':
            self.rows[0]['command']['deadline_at'] = deadline_at
        rows = self.rows + [self.rows[0]] if duplicate_rows else self.rows
        entries = [self.a, self.a] if duplicate_entries else [self.a]
        with patch.object(verifier, 'CANDIDATE_ROOT', Path('/tmp/candidate')), \
             patch.object(verifier.importlib.util, 'spec_from_file_location', return_value=fake_spec), \
             patch.object(verifier.importlib.util, 'module_from_spec', return_value=helper):
            return verifier.native_evidence(self.app, rows, entries)

    def test_receipt_fields_retained_and_checked(self):
        facts = self.native_facts()
        self.assertTrue(facts['all_valid'])
        captured = facts['operations'][0]['operations'][0]
        self.assertEqual(captured['receipt']['operation_id'], 'op')
        self.assertEqual(captured['receipt']['fence'], 2)
        self.assertEqual(captured['operation']['deadline'], 1000)
        for field in ('invocation_id', 'deadline', 'execution_id', 'lease_id', 'attempt',
                      'fence', 'effect_id', 'operation_id', 'tree_cleanup'):
            with self.subTest(field=field):
                self.assertFalse(self.native_facts(receipt_field=field)['all_valid'])

    def test_unentered_operations_and_wrong_command_rejected(self):
        self.assertFalse(self.native_facts(extra=True)['all_valid'])
        self.assertFalse(self.native_facts(command=False)['all_valid'])
        for count in (0, 2):
            self.assertFalse(self.native_facts(op_count=count)['all_valid'])
        self.assertFalse(self.native_facts(duplicate_rows=True)['all_valid'])
        self.assertFalse(self.native_facts(duplicate_entries=True)['all_valid'])

    def test_command_deadline_must_be_finite_and_exact(self):
        self.assertTrue(self.native_facts()['all_valid'])
        for value in ('missing', 1001, float('inf'), float('nan'), True):
            with self.subTest(value=value):
                self.assertFalse(self.native_facts(deadline_at=value)['all_valid'])

    def test_deadlines_match_created_and_frozen_seconds(self):
        self.assertTrue(self.budget_facts()['all_invocation_deadlines_at_or_before_root_deadline'])
        self.rows[1]['deadline'] = 900
        self.assertTrue(self.budget_facts()['all_invocation_deadlines_at_or_before_root_deadline'])
        self.rows[1]['created'] = 600
        self.rows[1]['deadline'] = 901
        self.assertFalse(self.budget_facts()['all_invocation_deadlines_at_or_before_root_deadline'])
        self.rows[1]['created'] = 800
        self.rows[0]['created'] = 699
        facts = self.budget_facts()
        self.assertFalse(facts['root_deadline_matches_created_and_seconds'])
        self.assertFalse(facts['run_limits_match_frozen_root_budget'])


if __name__ == '__main__':
    unittest.main()
