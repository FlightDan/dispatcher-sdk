"""A paired acceptance ID must not silently repeat a failed native scenario."""
import importlib.util
import ast
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

SPEC = importlib.util.spec_from_file_location('agent_verifier_scenario_reuse',
    Path(__file__).resolve().parents[1] / 'scripts' / 'verify_agent_control.py')
verifier = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(verifier)


class ScenarioReuseTests(unittest.TestCase):
    def test_native_call_uses_supported_artifact_type_for_platform(self):
        from dispatcher_sdk.agents import ApplicationSpec

        for platform_name, scenario, artifact_type in (
                ("Linux", "file_artifact", "file"), ("Windows", "text_artifact", "text")):
            with self.subTest(platform=platform_name), \
                    patch.object(verifier.platform, "system", return_value=platform_name):
                definition, prompt, actual = verifier.native_call_scenario("local/model", "MARKER")
                agent = ApplicationSpec({"writer": definition}).agent("writer").to_dict()
                self.assertEqual(scenario, actual)
                self.assertEqual(artifact_type, agent["output"]["declared"]["answer"]["type"])
                self.assertEqual(["answer"], agent["output"]["required"])
                self.assertEqual(["result.txt"] if platform_name == "Linux" else [], agent["files"]["write"])
                self.assertEqual(platform_name == "Linux", "file_write" in prompt)
                self.assertIn("artifact_publish", prompt)
                self.assertIn("MARKER", prompt)
                self.assertEqual(120, agent["budget"]["seconds"])
                self.assertEqual(4, agent["budget"]["agent_calls"])
                self.assertEqual(8, agent["budget"]["model_turns"])

    def test_fault_host_finish_forwards_observed_result_identity(self):
        source = next(value for value in verifier.native_foreground.__code__.co_consts
                      if isinstance(value, str) and 'def finish(' in value)
        definition = next(node for node in ast.parse(source).body
                          if isinstance(node, ast.FunctionDef) and node.name == 'finish')
        calls = []
        namespace = {'original': lambda *args, **kwargs: calls.append((args, kwargs))}
        exec(compile(ast.Module(body=[definition], type_ignores=[]), '<fault-host-finish>', 'exec'), namespace)
        observed = object()
        result = {'status': 'failed'}
        namespace['finish']('invocation', 'failed', result, _observed_result=observed)
        self.assertEqual(calls[0][0], ('invocation', 'failed', result))
        self.assertIs(calls[0][1]['_observed_result'], observed)

    def test_settlement_initialization_failure_preserves_location_without_message(self):
        from dispatcher_sdk.execution_kernel.settlement import SettlementJournal
        error = OSError('private database path or credential')
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            with patch.object(SettlementJournal, '__init__', side_effect=error):
                with verifier.observe_settlement_initialization(output):
                    with self.assertRaises(OSError) as caught:
                        SettlementJournal('unused')
            self.assertIs(caught.exception, error)
            facts = json.loads((output / 'settlement-initialization-failure.json').read_text())
            self.assertEqual('OSError', facts['exception_locations'][0]['exception_type'])
            self.assertTrue(facts['exception_locations'][0]['frames'])
            self.assertNotIn('private database', str(facts))

    def test_evidence_write_failure_does_not_replace_constructor_failure(self):
        from dispatcher_sdk.execution_kernel.settlement import SettlementJournal
        error = RuntimeError('original failure')
        with tempfile.TemporaryDirectory() as directory:
            with patch.object(SettlementJournal, '__init__', side_effect=error):
                with verifier.observe_settlement_initialization(Path(directory) / 'missing'):
                    with self.assertRaises(RuntimeError) as caught:
                        SettlementJournal('unused')
            self.assertIs(caught.exception, error)

    def test_failed_shared_scenario_runs_once_and_preserves_both_failures(self):
        for cases, function in ((('G03', 'G04'), 'native_dependencies'),
                                (('G05', 'G06'), 'native_groups_rework')):
            with self.subTest(cases=cases), tempfile.TemporaryDirectory() as directory:
                output = Path(directory) / 'evidence'
                args = ['verify', '--case', cases[0], '--case', cases[1],
                        '--layer', 'native', '--output', str(output)]
                with patch.object(verifier.sys, 'argv', args), \
                        patch.object(verifier, function, side_effect=RuntimeError('private failure')) as scenario:
                    self.assertEqual(1, verifier.main())
                self.assertEqual(1, scenario.call_count)
                report = json.loads((output / 'acceptance.json').read_text())
                for case in cases:
                    self.assertEqual('failed', report[case]['status'])
                    facts = json.loads((output / (case + '.json')).read_text())
                    self.assertEqual('RuntimeError', facts['exception_type'])
                    self.assertTrue(facts['exception_locations'])
                    self.assertNotIn('private failure', str(facts))

    def test_graph_success_does_not_claim_dependency_redelivery(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / 'evidence'
            args = ['verify', '--case', 'G04', '--layer', 'native', '--output', str(output)]
            with patch.object(verifier.sys, 'argv', args), \
                    patch.object(verifier, 'native_dependencies', return_value=('passed', {})):
                self.assertEqual(1, verifier.main())
            report = json.loads((output / 'acceptance.json').read_text())
            self.assertEqual('not_run', report['G04']['status'])
            facts = json.loads((output / 'G04.json').read_text())
            self.assertEqual('passed', facts['graph_scenario_status'])
            self.assertEqual('not_run', json.loads((output / 'G04.json').read_text())[
                'duplicate_dependency_event_redelivery'])
