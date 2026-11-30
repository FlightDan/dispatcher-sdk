import contextlib
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.application_budget import ApplicationBudget, BudgetError


def scope(owner, allowance=10):
    return {"run_id": "run", "owner": owner, "unit": "tokens",
            "allowance": allowance, "deadline": 100}


class ScopeInitializationTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.path = Path(self.directory.name) / "budget.sqlite3"
        self.now = 10
        self.budget = ApplicationBudget(self.path, clock=lambda: self.now)

    def observed(self, owner):
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            return db.execute("SELECT observed_at FROM application_budgets "
                              "WHERE run_id=? AND owner=? AND unit=?",
                              ("run", owner, "tokens")).fetchone()

    def test_replay_preserves_usage_unknown_and_clock_floor(self):
        specs = [scope("spent"), scope("unknown")]
        self.budget._ensure_scopes(specs)
        self.now = 20
        self.budget.reserve("run", "spent", "tokens", "spent-call", amount=4)
        self.budget.settle("run", "spent", "tokens", "spent-call", actual=3)
        self.budget.reserve("run", "unknown", "tokens", "unknown-call", amount=2)
        self.budget.settle("run", "unknown", "tokens", "unknown-call", actual=None)
        before = [self.budget.inspect("run", owner, "tokens") for owner in ("spent", "unknown")]
        floors = [self.observed(owner) for owner in ("spent", "unknown")]
        self.now = 30
        self.assertIsNone(self.budget._ensure_scopes(specs))
        self.assertEqual(before, [self.budget.inspect("run", owner, "tokens") for owner in ("spent", "unknown")])
        self.assertEqual(floors, [self.observed(owner) for owner in ("spent", "unknown")])
        self.assertEqual(before[0]["spent"], 3)
        self.assertEqual(before[1]["unknown_count"], 1)

    def test_conflict_rolls_back_prior_insert(self):
        self.budget.create("run", "existing", "tokens", allowance=10, deadline=100)
        with self.assertRaises(BudgetError):
            self.budget._ensure_scopes([scope("new"), scope("existing", 11)])
        self.assertIsNone(self.observed("new"))
        self.assertEqual(self.budget.inspect("run", "existing", "tokens")["allowance"], 10)

    def test_invalid_inputs_rejected_before_connection(self):
        invalid = [None, [scope("x")] * 65, [{}], [scope("valid"), scope("")],
                   [{**scope("x"), "allowance": True}], [{**scope("x"), "deadline": float("nan")}],
                   [{**scope("x"), "extra": 1}]]
        with patch.object(self.budget, "_connect", side_effect=AssertionError("connected")):
            for value in invalid:
                with self.subTest(value=value), self.assertRaises(ValueError):
                    self.budget._ensure_scopes(value)

    def test_clock_failure_rolls_back_all_inserts(self):
        samples = iter([10, float("nan")])
        self.budget._clock = lambda: next(samples)
        with self.assertRaises(BudgetError):
            self.budget._ensure_scopes([scope("first"), scope("second")])
        self.assertIsNone(self.observed("first"))
        self.assertIsNone(self.observed("second"))

    def test_invalid_history_rolls_back_all_new_scopes(self):
        self.budget.create("run", "existing", "tokens", allowance=10, deadline=100)
        original = self.budget._reservations
        def reservations(db, scope, **kwargs):
            if scope[1] == "existing":
                return iter([(None, "settled", 1)])
            return original(db, scope, **kwargs)
        with patch.object(self.budget, "_reservations", side_effect=reservations):
            with self.assertRaisesRegex(BudgetError, "invalid budget reservation amount"):
                self.budget._ensure_scopes([scope("first"), scope("existing"), scope("second")])
        self.assertIsNone(self.observed("first"))
        self.assertIsNone(self.observed("second"))
        self.assertEqual(self.budget.inspect("run", "existing", "tokens")["spent"], 0)

    def test_agent_rejects_invalid_model_history_before_sdk_dispatch(self):
        from dispatcher_sdk.agents import AgentApp, ApplicationSpec
        class NeverLaunch:
            def capabilities(self):
                return {"synthetic": True}
            def execute(self, request, context):
                raise AssertionError("invalid budget must not launch an adapter")
        spec = ApplicationSpec({'worker': {}}, defaults={'runtime': {'model': 'local/model'}})
        with AgentApp(spec, state_dir=Path(self.directory.name) / 'agent', adapter=NeverLaunch()) as app:
            original = app.budget._reservations
            def reservations(db, identity, **kwargs):
                if identity[2] == 'model_turns':
                    return iter([(None, 'settled', 1)])
                return original(db, identity, **kwargs)
            with patch.object(app.budget, '_reservations', side_effect=reservations), \
                    patch.object(app.orchestrator, 'create_run') as create_run, \
                    patch.object(app.runtime, 'command') as command:
                with self.assertRaisesRegex(BudgetError, 'invalid budget reservation amount'):
                    app.worker('input')
                create_run.assert_not_called()
                command.assert_not_called()


if __name__ == "__main__":
    unittest.main()
