import unittest
from dataclasses import FrozenInstanceError

from dispatcher_sdk.agents.validation import (
    ValidationContext, ValidationResult, ValidatorExecutionError, ValidatorRegistry,
)


def context(response=None, artifacts=None):
    return ValidationContext(role="author", instance="i1", run="run1", problem="p1", round=1,
                             session="s1", response=response, artifacts=artifacts or {})


class ValidationTests(unittest.TestCase):
    def test_all_outcomes(self):
        registry = ValidatorRegistry()
        for status in ("passed", "continue", "blocked"):
            registry.register(status, lambda ctx, status=status: ValidationResult(status, {"detail": status}))
            result = registry.validate(status, context())
            self.assertEqual((result.status, result.feedback), (status, {"detail": status}))

    def test_errors_are_distinct_and_safe(self):
        registry = ValidatorRegistry()
        def fail(_):
            raise RuntimeError("secret-token")
        registry.register("throws", fail)
        registry.register("malformed", lambda _: {"status": "passed"})
        for name, code in (("throws", "validator_execution_failed"),
                           ("malformed", "invalid_validator_result"),
                           ("missing", "validator_not_registered")):
            with self.subTest(name=name), self.assertRaises(ValidatorExecutionError) as error:
                registry.validate(name, context())
            self.assertEqual(error.exception.code, code)
            self.assertNotIn("secret-token", str(error.exception))
        with self.assertRaises(ValueError):
            registry.register("__import__('x')", lambda _: None)
        with self.assertRaises(ValueError):
            registry.register("throws", lambda _: None)

    def test_snapshots_and_feedback_cannot_mutate_original(self):
        response = {"text": ["original"]}
        artifacts = {"doc": {"items": [1]}}
        ctx = context(response, artifacts)
        response["text"].append("external")
        artifacts["doc"]["items"].append(2)
        def validator(snapshot):
            snapshot.response["text"].append("validator")
            snapshot.artifacts["doc"]["items"].append(3)
            with self.assertRaises(FrozenInstanceError):
                snapshot.role = "other"
            return ValidationResult("continue", {"items": [4]})
        registry = ValidatorRegistry()
        registry.register("check", validator)
        result = registry.validate("check", ctx)
        result.feedback["items"].append(5)
        self.assertEqual(ctx.response, {"text": ["original"]})
        self.assertEqual(ctx.artifacts, {"doc": {"items": [1]}})
        self.assertEqual(result.feedback, {"items": [4]})
        self.assertEqual(response, {"text": ["original", "external"]})

    def test_invalid_json_status_and_identity(self):
        cycle = []
        cycle.append(cycle)
        for value in (float("nan"), float("inf"), {1: "x"}, (1,), cycle, object()):
            with self.subTest(value=type(value)), self.assertRaises(ValueError):
                ValidationResult("passed", value)
        with self.assertRaises(ValueError):
            ValidationResult("success")
        with self.assertRaises(ValueError):
            context(response={"x": object()})
        with self.assertRaises(ValueError):
            ValidationContext(role="a", instance="i", run="r", problem="p", round=True,
                              session=None, response=None, artifacts={})


if __name__ == "__main__":
    unittest.main()
