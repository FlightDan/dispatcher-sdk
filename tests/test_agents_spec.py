import tempfile
import unittest
from pathlib import Path

from dispatcher_sdk.agents.spec import AgentConfigurationError, AgentSpec, ApplicationSpec
from dispatcher_sdk.agents.references import AgentRef, ArtifactRef


class AgentSpecTests(unittest.TestCase):
    def test_cancel_grace_is_explicit_nonnegative_configuration(self):
        self.assertEqual(2, ApplicationSpec({"worker": {}}).agent("worker").to_dict()["recovery"]["cancel_grace_seconds"])
        self.assertEqual(0, ApplicationSpec({"worker": {"recovery": {"cancel_grace_seconds": 0}}}).agent("worker").to_dict()["recovery"]["cancel_grace_seconds"])
        for value in (-1, True, 1.5, None):
            with self.subTest(value=value), self.assertRaises(AgentConfigurationError):
                ApplicationSpec({"worker": {"recovery": {"cancel_grace_seconds": value}}})

    def test_resolution_copy_and_list_replacement(self):
        defaults = {"tags": ["default"], "budget": {"seconds": 100}}
        override = {"tags": [], "budget": {"agent_calls": 10}}
        spec = ApplicationSpec({"coder": AgentSpec("coder", **override)}, defaults)
        defaults["tags"].append("mutated")
        override["tags"].append("mutated")
        result = spec.to_dict()
        self.assertEqual(result["agents"]["coder"]["tags"], [])
        self.assertEqual(result["agents"]["coder"]["budget"]["seconds"], 100)
        self.assertEqual(result["agents"]["coder"]["budget"]["agent_calls"], 10)
        result["agents"]["coder"]["tags"].append("mutated")
        self.assertEqual(spec.agent("coder").to_dict()["tags"], [])
        self.assertEqual(spec.agent("coder").name, "coder")

    def test_equivalent_yaml_and_python(self):
        try:
            import yaml  # noqa: F401
        except ImportError:
            self.skipTest("optional PyYAML not installed")
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "config.yaml"
            path.write_text("schema_version: 1\ndefaults:\n  tags: [base]\nagents:\n  coder:\n    tags: []\n    prompt: hello\n", encoding="utf-8")
            yaml_spec = ApplicationSpec.from_yaml(path)
        python_spec = ApplicationSpec({"coder": AgentSpec("coder", tags=[], prompt="hello")}, {"tags": ["base"]})
        self.assertEqual(yaml_spec.to_dict(), python_spec.to_dict())

    def test_invalid_configuration(self):
        for config in [
            {"agents": {"a": {"bad": True}}},
            {"agents": {"a": {"tags": None}}},
            {"agents": {"a": {"tools": {"shell": "yes"}}}},
            {"agents": {"a": {"budget": {"seconds": 3601}}}},
            {"agents": {"a": {"dependencies": ["b"]}, "b": {"dependencies": ["a"]}}},
            {"agents": {"a": {"inputs": {"v": {"ref": "b.output"}}}}},
            {"agents": {"a": {"resources": {"memory": {"capacity_bytes": 100}}}}},
            {"agents": {"a": {"inputs": {"x": object()}}}},
        ]:
            with self.subTest(config=config), self.assertRaises(AgentConfigurationError):
                ApplicationSpec.from_mapping(config)

    def test_yaml_duplicate_and_object_rejected(self):
        try:
            import yaml  # noqa: F401
        except ImportError:
            self.skipTest("optional PyYAML not installed")
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "config.yaml"
            for content in ("agents:\n  a: {}\n  a: {}\n", "agents: !!python/object/apply:os.system ['true']\n"):
                path.write_text(content, encoding="utf-8")
                with self.assertRaises(AgentConfigurationError):
                    ApplicationSpec.from_yaml(path)

    def test_recursive_values_and_depth_are_configuration_errors(self):
        cyclic = {}
        cyclic["self"] = cyclic
        for field in ("inputs", "output"):
            payload = cyclic if field == "inputs" else {"declared": cyclic}
            with self.subTest(field=field), self.assertRaisesRegex(AgentConfigurationError, "cyclic configuration"):
                ApplicationSpec({"a": {field: payload}})
        nested = value = {}
        for _ in range(70):
            value["next"] = {}
            value = value["next"]
        with self.assertRaisesRegex(AgentConfigurationError, "maximum nesting depth"):
            ApplicationSpec({"a": {"inputs": nested}})

    def test_yaml_recursive_alias_is_configuration_error(self):
        try:
            import yaml  # noqa: F401
        except ImportError:
            self.skipTest("optional PyYAML not installed")
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "config.yaml"
            path.write_text("agents:\n  a:\n    inputs:\n      data: &loop {next: *loop}\n", encoding="utf-8")
            with self.assertRaises(AgentConfigurationError):
                ApplicationSpec.from_yaml(path)

    def test_recursive_free_map_inheritance_and_unknown_nested_reference(self):
        spec = ApplicationSpec({"a": {"inputs": {"data": {"child": {"new": 3}, "items": []}}}},
                               {"inputs": {"data": {"child": {"old": 1}, "items": [1]}}})
        self.assertEqual(spec.agent("a").to_dict()["inputs"]["data"],
                         {"child": {"old": 1, "new": 3}, "items": []})
        with self.assertRaisesRegex(AgentConfigurationError, "unknown agent"):
            ApplicationSpec({"a": {"inputs": {"data": [{"ref": "missing.output"}]}}})
        with self.assertRaises(ValueError):
            AgentRef("a", [])

    def test_large_acyclic_graph_and_declared_targets(self):
        agents = {f"a{i}": {"dependencies": [f"a{i + 1}"]} for i in range(1199)}
        agents["a1199"] = {}
        ApplicationSpec(agents)
        agents["a1199"] = {"dependencies": ["a0"]}
        with self.assertRaisesRegex(AgentConfigurationError, "cycle"):
            ApplicationSpec(agents)
        for settings in ({"access": {"invoke": ["missing"]}},
                         {"supervision": {"diagnostic_agent": "missing"}},
                         {"recovery": {"rework": "missing"}},
                         {"output": {"required": ["missing"]}}):
            with self.subTest(settings=settings), self.assertRaises(AgentConfigurationError):
                ApplicationSpec({"a": settings})
        ApplicationSpec({"a": {"access": {"invoke": ["*"]},
                               "output": {"required": ["result"], "declared": {"result": {}}}}})

    def test_references(self):
        self.assertEqual(str(AgentRef.parse("coder.output")), "coder.output")
        self.assertEqual(str(ArtifactRef.parse("coder.artifacts.patch")), "coder.artifacts.patch")
        for value in ("latest.output", "coder.output;evil", "coder.artifacts"):
            if value == "latest.output":
                # A role named latest is a literal role, not a global selector.
                continue
            with self.assertRaises(ValueError):
                AgentRef.parse(value)
        app = ApplicationSpec({"coder": {}, "reviewer": {"inputs": {"patch": {"ref": "coder.artifacts.patch"}}}})
        self.assertEqual(app.agent("reviewer").to_dict()["inputs"]["patch"]["ref"], "coder.artifacts.patch")

if __name__ == "__main__":
    unittest.main()
