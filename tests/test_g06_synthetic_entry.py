"""Exercise copied G06 entry plumbing with test-only environment and case bodies.

No candidate, model, provider, or SDK operation is used. The copied script is
created only in a private temporary directory and is not an executable product.
"""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
import venv


ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = ROOT / 'scripts'


@unittest.skipUnless(sys.platform == 'linux' and hasattr(os, 'pidfd_open'), 'Linux pidfds required')
class SyntheticEntryTests(unittest.TestCase):
    def test_copied_entry_runs_outer_controller_and_actual_worker_exec(self):
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            scripts = base / 'test-only-scripts'
            scripts.mkdir()
            for name in ('agent_fault_supervisor.py', 'g06_proxy_observer.py',
                         'g06_native_identity_observer.py', 'g06_stream_observer.py'):
                shutil.copyfile(SCRIPTS / name, scripts / name)
            source = (SCRIPTS / 'verify_agent_groups_negatives_native.py').read_text()
            synthetic = '''\n# Test-only environment and bodies; no SDK or provider is called.\nimport types\n_distribution = types.SimpleNamespace(locate_file=lambda _: Path(sys.prefix) / 'lib')\nimportlib.metadata.distribution = lambda _: _distribution\ndef verify_candidate():\n    return {'comparison_wheel': str(WHEEL), 'product_file_count': 1, 'product_parity': True, 'distribution_root': str(Path(sys.prefix) / 'lib')}\n_pkg = types.ModuleType('dispatcher_sdk'); _pkg.__path__ = []\n_agents = types.ModuleType('dispatcher_sdk.agents'); _agents.__path__ = []\n_opencode = types.ModuleType('dispatcher_sdk.agents.opencode')\n_opencode.MeteredProxy = type('SyntheticProxy', (), {})\nsys.modules.update({'dispatcher_sdk': _pkg, 'dispatcher_sdk.agents': _agents, 'dispatcher_sdk.agents.opencode': _opencode})\ndef _synthetic_case(*_):\n    Path(os.environ['G06_SYNTHETIC_SENTINEL']).touch()\n    return True, {'native': {'all_valid': True}}\nambiguous = missing_reference = group_missing_output = _synthetic_case\n'''
            source = source.replace("if __name__ == '__main__':", synthetic + "\nif __name__ == '__main__':")
            verifier = scripts / 'verify_agent_groups_negatives_native.py'
            verifier.write_text(source)
            root = base / 'candidate-synthetic'
            candidate_scripts = root / 'source/scripts'
            candidate_scripts.mkdir(parents=True)
            shutil.copyfile(scripts / 'agent_fault_supervisor.py', candidate_scripts / 'agent_fault_supervisor.py')
            (candidate_scripts / 'verify_agent_control.py').write_text('''import sys\nfrom pathlib import Path\ndef native_environment(*_):\n    return None, None, None, {'module': str(Path(sys.prefix) / 'lib/fixture.py'), 'interpreter': sys.executable, 'version': '0.8'}\n''')
            install = root / 'venv'
            venv.EnvBuilder(with_pip=False).create(install)
            output = base / 'evidence'
            command = [sys.executable, '-I', str(verifier), '--candidate-label', 'candidate-synthetic',
                       '--candidate-root', str(root), '--install-root', str(install),
                       '--wheel', str(root / 'synthetic.whl'), '--expected-version', '0.8',
                       '--output', str(output), '--opencode', 'synthetic', '--model', 'synthetic',
                       '--total-timeout', '30']
            clean_env = {k: v for k, v in os.environ.items()
                         if k not in ('G06_SUPERVISOR_FD', 'G06_CONTROLLER_FD')}
            case_sentinel = base / 'case-body-entered'
            clean_env['G06_SYNTHETIC_SENTINEL'] = str(case_sentinel)
            direct = subprocess.run([*command, '--internal-controller'], env=clean_env,
                                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=5)
            self.assertNotEqual(direct.returncode, 0)
            self.assertFalse(output.exists())
            sentinel = base / 'worker-bypassed'
            direct_worker = subprocess.run([sys.executable, '-I', str(verifier), '--worker-exec',
                sys.executable, '-c', 'from pathlib import Path; import sys; Path(sys.argv[1]).touch()', str(sentinel)],
                env=clean_env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=5)
            self.assertNotEqual(direct_worker.returncode, 0)
            self.assertFalse(sentinel.exists())
            direct_case = subprocess.run([*command, '--case-worker', 'ambiguous_reference'], env=clean_env,
                                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=5)
            self.assertNotEqual(direct_case.returncode, 0)
            self.assertFalse(case_sentinel.exists())
            self.assertFalse(output.exists())
            result = subprocess.run(command, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                    stderr=subprocess.PIPE, text=True, timeout=40, env=clean_env)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertTrue(case_sentinel.exists())
            final = json.loads(output.with_name('evidence.final-report.json').read_text())
            self.assertEqual(final['status'], 'passed')
            self.assertTrue(final['outer_supervision']['cleanup_confirmed'])
            cases = final['validated_controller']['cases']
            self.assertEqual(set(cases), {'ambiguous_reference', 'missing_reference', 'group_required_output'})
            for case in cases.values():
                self.assertEqual(case['status'], 'passed')
                self.assertTrue(case['supervision']['cleanup_confirmed'])
                self.assertEqual(case['supervision']['root_exit'], 0)


if __name__ == '__main__':
    unittest.main()
