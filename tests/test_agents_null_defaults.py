"""Explicit null does not stand for omitted application defaults."""
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from dispatcher_sdk.agents.spec import AgentConfigurationError, ApplicationSpec


class NullApplicationDefaultsTests(unittest.TestCase):
    def test_mapping_rejects_null_and_omission_inherits(self):
        with self.assertRaisesRegex(AgentConfigurationError, '^defaults: must be a mapping$'):
            ApplicationSpec.from_mapping({'defaults': None, 'agents': {'worker': {}}})
        spec = ApplicationSpec.from_mapping({'agents': {'worker': {}}})
        self.assertEqual(3600, spec.agent('worker').to_dict()['budget']['seconds'])
        self.assertEqual(spec.to_dict(), ApplicationSpec({'worker': {}}).to_dict())
        self.assertEqual(spec.to_dict(), ApplicationSpec({'worker': {}}, defaults={}).to_dict())
        with self.assertRaisesRegex(AgentConfigurationError, '^defaults: must be a mapping$'):
            ApplicationSpec({'worker': {}}, defaults=None)

    def test_yaml_rejects_explicit_null_and_omission_inherits(self):
        try:
            import yaml  # noqa: F401
        except ImportError:
            self.skipTest('optional PyYAML not installed')
        with TemporaryDirectory() as directory:
            path = Path(directory) / 'agents.yaml'
            path.write_text('defaults: null\nagents:\n  worker: {}\n', encoding='utf-8')
            with self.assertRaisesRegex(AgentConfigurationError, '^defaults: must be a mapping$'):
                ApplicationSpec.from_yaml(str(path))
            path.write_text('agents:\n  worker: {}\n', encoding='utf-8')
            self.assertEqual(3600, ApplicationSpec.from_yaml(str(path)).agent('worker').to_dict()['budget']['seconds'])

    def test_nullable_settings_and_json_values_remain_allowed(self):
        spec = ApplicationSpec.from_mapping({'defaults': {'prompt': None, 'inputs': {'value': None}},
                                             'agents': {'worker': {}}})
        effective = spec.agent('worker').to_dict()
        self.assertIsNone(effective['prompt'])
        self.assertIsNone(effective['inputs']['value'])

    def test_from_mapping_does_not_pass_private_sentinel_to_subclasses(self):
        class DerivedSpec(ApplicationSpec):
            def __init__(self, agents, defaults=None, schema_version=1):
                if defaults is None:
                    super().__init__(agents, schema_version=schema_version)
                else:
                    super().__init__(agents, dict(defaults), schema_version)

        spec = DerivedSpec.from_mapping({'agents': {'worker': {}}})
        self.assertIsInstance(spec, DerivedSpec)
        self.assertEqual(3600, spec.agent('worker').to_dict()['budget']['seconds'])
        with self.assertRaisesRegex(AgentConfigurationError, '^defaults: must be a mapping$'):
            DerivedSpec.from_mapping({'defaults': None, 'agents': {'worker': {}}})
