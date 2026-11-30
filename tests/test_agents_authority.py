import unittest
from dataclasses import FrozenInstanceError

from dispatcher_sdk.agents.authority import AdmissionOrigin
from dispatcher_sdk.execution_kernel.contracts import EffectRecord


def record(**updates):
    data = dict(effect_id="effect", execution_id="execution", name="agent.call.admission",
                request={"payload": [1]}, state="committed", lease_id="lease", claim_id="claim",
                attempt=1, fence=2, prepared_at=1, response={"admitted": True}, committed_at=2,
                indeterminate_at=None, recovery_id=None, recovery_decision=None, resolved_at=None, revision=2)
    data.update(updates)
    return EffectRecord(**data)


def origin(request=None, response=None):
    return AdmissionOrigin(effect_id="effect", execution_id="execution", lease_id="lease", attempt=1, fence=2,
                           request={"payload": [1]} if request is None else request,
                           response={"admitted": True} if response is None else response)


class AuthorityTests(unittest.TestCase):
    def test_only_matching_ordinary_commit_admits(self):
        expected = origin()
        self.assertEqual(expected.classify(record()), "admitted")
        changes = ({"effect_id": "different"}, {"execution_id": "other"}, {"lease_id": "other"},
                   {"attempt": 2}, {"fence": 3}, {"name": "other"},
                   {"request": {"payload": [2]}}, {"response": {"admitted": False}})
        for change in changes:
            with self.subTest(change=change):
                self.assertEqual(expected.classify(record(**change)), "rejected")
        self.assertEqual(expected.classify(None), "unknown")
        self.assertEqual(expected.classify({"state": "committed"}), "unknown")

    def test_pending_and_recovered_commits_never_admit(self):
        expected = origin()
        self.assertEqual(expected.classify(record(state="prepared", claim_id=None, response=None, committed_at=None)), "pending")
        self.assertEqual(expected.classify(record(state="performing", response=None, committed_at=None)), "pending")
        recovered = record(indeterminate_at=1.5, recovery_id="recovery", recovery_decision="applied", resolved_at=2)
        self.assertEqual(expected.classify(recovered), "unknown")
        self.assertEqual(expected.classify(record(state="indeterminate", response=None, committed_at=None,
                                                   indeterminate_at=1.5)), "unknown")

    def test_frozen_snapshots_and_strict_json(self):
        request, response = {"payload": [1]}, {"admitted": True}
        expected = origin(request, response)
        request["payload"].append(2)
        response["admitted"] = False
        expected.request["payload"].append(3)
        self.assertEqual(expected.classify(record()), "admitted")
        with self.assertRaises(FrozenInstanceError):
            expected.fence = 4
        for bad in (float("nan"), {1: "a"}, (1,), object()):
            with self.subTest(bad=type(bad)), self.assertRaises(ValueError):
                origin(bad)
        with self.assertRaises(ValueError):
            AdmissionOrigin(effect_id="e", execution_id="x", lease_id="l", attempt=True, fence=1,
                            request=None, response=None)

    def test_canonical_json_keeps_types_and_ignores_object_order(self):
        expected = origin({"b": 1, "a": True}, {"x": [1]})
        self.assertEqual(expected.classify(record(request={"a": True, "b": 1}, response={"x": [1]})), "admitted")
        self.assertEqual(expected.classify(record(request={"a": 1, "b": 1}, response={"x": [1]})), "rejected")


if __name__ == "__main__":
    unittest.main()
