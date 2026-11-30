import unittest

from dispatcher_sdk.agents.bindings import BindingError, resolve_bindings


SCOPE = {"run_id": "run", "problem_id": "problem", "round": 2}


def candidate(agent, **changes):
    row = {**SCOPE, "agent": agent, "invocation_id": agent + "-1", "state": "succeeded",
           "result": {"value": {"output": agent + " output"}},
           "artifacts": {"patch": {"path": agent + ".diff"}},
           "progress": {"fraction": 1}, "config": {"tags": [agent]}}
    row.update(changes)
    return row


def resolve(config, candidates):
    return resolve_bindings(config, candidates, **SCOPE)


class BindingTests(unittest.TestCase):
    def assert_code(self, code, config, candidates):
        with self.assertRaises(BindingError) as caught:
            resolve(config, candidates)
        self.assertEqual(caught.exception.code, code)

    def test_nested_two_producers_and_exact_bindings(self):
        cfg = {"dependencies": ["reviewer", "reviewer"], "inputs": {
            "items": [{"ref": "coder.output"}, {"nested": {"ref": "reviewer.artifacts.patch"}}],
            "status": {"ref": "coder.status"}, "progress": {"ref": "coder.progress"},
            "tags": {"ref": "reviewer.tags"}, "literal": "coder.output"}}
        rows = [candidate("coder"), candidate("reviewer")]
        values, bindings = resolve(cfg, rows)
        self.assertEqual(values, {"items": ["coder output", {"nested": {"path": "reviewer.diff"}}],
                                  "status": "succeeded", "progress": {"fraction": 1},
                                  "tags": ["reviewer"], "literal": "coder.output"})
        self.assertEqual(bindings[0], {"agent": "reviewer", "invocation_id": "reviewer-1", "member": None, "path": None})
        self.assertEqual(bindings[2], {"agent": "reviewer", "invocation_id": "reviewer-1", "member": "artifacts.patch", "path": ["items", 1, "nested"], "version": 1})
        values["tags"].append("changed")
        self.assertEqual(rows[1]["config"]["tags"], ["reviewer"])

    def test_isolation_and_ambiguous_duplicate(self):
        cfg = {"inputs": {"x": {"ref": "coder.output"}}, "dependencies": []}
        wrong = [candidate("coder", run_id="other"), candidate("coder", problem_id="other"), candidate("coder", round=3)]
        self.assert_code("waiting", cfg, wrong)
        values, _ = resolve(cfg, wrong + [candidate("coder")])
        self.assertEqual(values["x"], "coder output")
        self.assert_code("ambiguous", cfg, [candidate("coder"), candidate("coder", invocation_id="coder-2")])
        self.assert_code("ambiguous", cfg, [candidate("coder"), candidate("coder")])

    def test_wait_failure_and_missing(self):
        cfg = {"inputs": {"x": {"ref": "coder.artifacts.patch"}}, "dependencies": ["reviewer"]}
        self.assert_code("waiting", cfg, [candidate("coder")])
        self.assert_code("waiting", cfg, [candidate("coder", state="submitted"), candidate("reviewer")])
        for state in ("failed", "cancelled", "recovery_required"):
            self.assert_code("upstream_failure", cfg, [candidate("coder"), candidate("reviewer", state=state)])
        self.assert_code("missing_input", cfg, [candidate("coder", artifacts={}), candidate("reviewer")])

    def test_invalid_refs_and_literal_ref_input_name(self):
        for value in ({"ref": "coder.output.x"}, {"ref": "coder.output", "extra": 1}, {"ref": 5}):
            self.assert_code("invalid_ref", {"inputs": {"x": value}, "dependencies": []}, [])
        self.assertEqual(resolve({"inputs": {"ref": "literal"}, "dependencies": []}, []), ({"ref": "literal"}, []))

    def test_artifact_version_scoped_and_copied(self):
        cfg = {"inputs": {"patch": {"ref": "coder.artifacts.patch"}}, "dependencies": []}
        chosen = candidate("coder", artifact_versions={"patch": 2}, artifacts={"patch": {"lines": [1]}})
        wrong = [candidate("coder", round=1, artifact_versions={"patch": 9}),
                 candidate("coder", run_id="other", artifact_versions={"patch": 8})]
        value, bindings = resolve(cfg, wrong + [chosen])
        self.assertEqual(bindings, [{"agent": "coder", "invocation_id": "coder-1",
            "member": "artifacts.patch", "path": ["patch"], "version": 2}])
        value["patch"]["lines"].append(2)
        self.assertEqual(chosen["artifacts"]["patch"]["lines"], [1])
        self.assertEqual(chosen["artifact_versions"], {"patch": 2})
        for versions in (None, {}, {"patch": 0}, {"patch": -1}, {"patch": True},
                         {"patch": 2.0}, {"patch": "2"}, []):
            with self.subTest(versions=versions):
                self.assert_code("missing_input", cfg, [candidate("coder", artifact_versions=versions)])


if __name__ == "__main__":
    unittest.main()
