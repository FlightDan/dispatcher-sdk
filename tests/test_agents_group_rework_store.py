import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from dispatcher_sdk.agents.store import AgentConflictError, AgentStore


class GroupReworkStoreTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "control.sqlite3"
        self.store = AgentStore(self.path)
        self.config = {"budget": {"seconds": 300}, "completion": {"mode": "response"}}
        self.root = self.store.accept("root", "planner", "v", self.config, {}, "prompt", plan={})

    def node(self, key, *, round=0, group=None, input=None, bindings=None, parent=None):
        return self.store.node(self.root, key=key, agent="worker", config=self.config,
            input=input, prompt="work", bindings=[] if bindings is None else bindings,
            parent_invocation_id=parent or self.root["invocation_id"], depth=1, round=round, group_id=group)

    def reviewed(self, group, key, round=0, feedback=None):
        members = self.store.group_get(group)["members"]
        bindings = [{"group_id": group, "invocation_id": item} for item in members]
        bindings.extend(feedback or [])
        review = self.node(key, round=round, input={"group": {"group_id": group}}, bindings=bindings)
        self.store.stage(review["invocation_id"], {}, 0)
        self.store.artifact(review["invocation_id"], "verdict", "change")
        self.store.finish(review["invocation_id"], "succeeded", {"status": "succeeded"})
        return review["invocation_id"]

    def source(self):
        group = self.store.group_open(self.root, "open", {"op": "open"})["group_id"]
        member = self.node("member", group=group)
        self.store.group_close(self.root, group, "close", {"op": "close"})
        return group, member, self.reviewed(group, "review")

    def test_replay_lineage_next_round_and_owner_round_checks(self):
        group, member, review = self.source()
        origin = {"op": "rework"}
        successor = self.store.group_rework(self.root, group, review, "rework", origin)
        self.assertEqual(successor, self.store.group_rework(self.root, group, review, "rework", origin))
        self.assertEqual(successor["round"], 1)
        self.assertEqual(successor["lineage"], {"source_group_id": group, "review_invocation_id": review, "logical_reviewer_id": review})
        self.assertIsNone(self.store.group_get(group)["lineage"])
        with self.assertRaises(AgentConflictError):
            self.store.group_rework(self.root, group, review, "rework", {"op": "different"})
        with self.assertRaises(AgentConflictError):
            self.store.group_open(self.root, "rework", origin)
        with self.assertRaises(PermissionError):
            self.node("wrong-round", group=successor["group_id"], round=0)
        new = self.node("new-member", group=successor["group_id"], round=1)
        self.assertEqual(new["round"], 1)
        self.store.group_close(self.root, successor["group_id"], "close-1", {})
        prior = self.store.get(review)
        identity = {key: prior[key] for key in ("invocation_id", "agent", "run_id", "problem_id", "round")}
        feedback = [{**identity, "member": "output", "path": ["review_feedback", "output"]},
                    {**identity, "member": "artifacts.verdict", "version": 1,
                     "path": ["review_feedback", "artifacts", "verdict"]}]
        for index, bad in enumerate((
                {**feedback[0], "invocation_id": member["invocation_id"]},
                {**feedback[0], "group_id": "foreign"},
                {**feedback[0], "path": ["other", "output"]},
                {**feedback[1], "version": 2},
                {**feedback[1], "member": "artifacts.unknown", "path": ["review_feedback", "artifacts", "unknown"]},
                {**feedback[0], "round": 1})):
            invalid = self.reviewed(successor["group_id"], f"bad-review-{index}", round=1, feedback=[bad])
            with self.subTest(binding=bad), self.assertRaises(AgentConflictError):
                self.store.group_rework(self.root, successor["group_id"], invalid, f"invalid-{index}", {})
        review2 = self.reviewed(successor["group_id"], "review-2", round=1, feedback=feedback)
        next_group = self.store.group_rework(self.root, successor["group_id"], review2, "rework-2", {})
        self.assertEqual(next_group["round"], 2)
        self.assertEqual(next_group["lineage"], {"source_group_id": successor["group_id"], "review_invocation_id": review2, "logical_reviewer_id": review})
        self.assertEqual(AgentStore(self.path).group_get(next_group["group_id"]), next_group)

    def test_unclosed_wrong_review_scope_and_missing_bindings(self):
        group = self.store.group_open(self.root, "open", {})["group_id"]
        member = self.node("member", group=group)
        with self.assertRaises(AgentConflictError):
            self.store.group_rework(self.root, group, member["invocation_id"], "rw", {})
        self.store.group_close(self.root, group, "close", {})
        pending = self.node("not-succeeded", input={"group": {"group_id": group}},
                            bindings=[{"group_id": group, "invocation_id": member["invocation_id"]}])
        with self.assertRaises(AgentConflictError):
            self.store.group_rework(self.root, group, pending["invocation_id"], "pending", {})
        for key, value, bindings, round in (
            ("wrong-group", {"group": {"group_id": "other"}}, [{"group_id": group, "invocation_id": member["invocation_id"]}], 0),
            ("missing-member", {"group": {"group_id": group}}, [], 0),
            ("extra-member", {"group": {"group_id": group}}, [{"group_id": group, "invocation_id": member["invocation_id"]}, {"group_id": group, "invocation_id": "extra"}], 0),
            ("wrong-round", {"group": {"group_id": group}}, [{"group_id": group, "invocation_id": member["invocation_id"]}], 1)):
            review = self.node(key, input=value, bindings=bindings, round=round)
            self.store.finish(review["invocation_id"], "succeeded", {"status": "succeeded"})
            with self.subTest(key=key), self.assertRaises(AgentConflictError):
                self.store.group_rework(self.root, group, review["invocation_id"], key, {})
        other = self.store.accept("other", "planner", "v", self.config, {}, "prompt", plan={})
        with self.assertRaises(PermissionError):
            self.store.group_rework(other, group, member["invocation_id"], "rw", {})
        self.store.cancel(self.root["invocation_id"])
        with self.assertRaises(PermissionError):
            self.store.group_rework(self.root, group, member["invocation_id"], "rw", {})

    def test_only_one_concurrent_successor(self):
        group, _, review = self.source()
        barrier = threading.Barrier(2)
        def create(request):
            barrier.wait()
            try:
                return self.store.group_rework(self.root, group, review, request, {"request": request})
            except AgentConflictError:
                return None
        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(create, request) for request in ("a", "b")]
            values = [item.result() for item in futures]
        self.assertEqual(sum(value is not None for value in values), 1)
        self.assertEqual(len(self.store.groups_for_run(self.root["run_id"])), 2)


if __name__ == "__main__":
    unittest.main()
