"""Seeded randomized stateful model-checking of Invariants I1-I5 across SQLite and PostgreSQL."""

from __future__ import annotations

import os
from pathlib import Path
import random
import time
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import pytest
import sqlalchemy as sa

from _concurrency_harness import assert_sdk_invariants
from dispatcher_sdk import (
    BlobStore,
    BudgetError,
    BudgetSpec,
    ContractError,
    Decision,
    GitStore,
    RecoveryOutcome,
    WorkspaceBusyError,
)
from dispatcher_sdk.agents._lifecycle import validate_and_prepare_invoke_tx
from dispatcher_sdk.agents.permissions import PermissionJournal
from dispatcher_sdk.core._tables import sdk_invocations, sdk_mailbox
from dispatcher_sdk.core.budget import BudgetLedger
from dispatcher_sdk.core.db import DatabaseManager
from dispatcher_sdk.workflows.convergence import apply_unified_decision
from dispatcher_sdk.workflows.store import WorkflowStore


class SDKStatefulModelMachine:
    """Deterministic PRNG-driven state machine auditing I1-I5 after every transition."""

    def __init__(self, db: DatabaseManager, work_dir: Path, seed: int) -> None:
        self.db = db
        self.rng = random.Random(seed)
        self.seed = seed
        self.store = WorkflowStore(db)
        self.ledger = BudgetLedger(db)
        self.blobs = BlobStore(work_dir / "blobs")
        self.git = GitStore(work_dir / "repo.git")
        src_dir = work_dir / "seed_src"
        src_dir.mkdir(parents=True, exist_ok=True)
        (src_dir / "README.md").write_text(f"seed={seed}\n", encoding="utf-8")
        self.base_commit = self.git.import_directory(src_dir, ref_name="refs/sdk/base")

        self.fake_app = SimpleNamespace(
            db=db,
            permissions=PermissionJournal(db),
            application_key="stateful",
            _agents={
                "worker": {"mailbox": {"policy": "replace_pending"}},
                "guard_role": {"mailbox": {"policy": "reject"}},
                "sub_cancelled": {
                    "lifetime": "service",
                    "trigger": {"mode": "state", "events": ["worker.cancelled"], "session_key": "s-can"},
                },
            },
            _triggers_paused=False,
            _closed=False,
        )
        with db.begin() as conn:
            self.fake_app.permissions.assert_allowed_in_tx(conn, "worker")
            self.fake_app.permissions.assert_allowed_in_tx(conn, "guard_role")

        self.history: list[str] = []
        self.runs: list[str] = []
        self.effect_owners: dict[tuple[str, str], str] = {}
        self.settled_effects: dict[tuple[str, str], Any] = {}
        self.delivered_mail: dict[str, dict[str, Any]] = {}
        self.budget_scopes: list[str] = []

    def _pick_run(self) -> str | None:
        return self.rng.choice(self.runs) if self.runs else None

    def rule_create_run(self) -> None:
        rid = f"run-{len(self.runs) + 1}"
        self.store.create_or_get_run(rid, "stateful_wf", {"seed": self.seed, "idx": len(self.runs)})
        self.runs.append(rid)
        b_scope = f"budget:{rid}"
        self.ledger.initialize_scope(
            scope_id=b_scope,
            root_run_id=rid,
            configured=BudgetSpec(tokens=200, model_turns=50, agent_calls=50),
        )
        self.budget_scopes.append(b_scope)

    def rule_register_and_settle_ticket(self) -> None:
        rid = self._pick_run()
        if rid is None:
            return
        run = self.store.get_run(rid)
        if run["status"] != "running":
            return
        slot = self.rng.choice(("maker", "builder", "packager"))
        tid = f"root/{slot}"
        inp_digest = f"d-{self.rng.randint(1, 3)}"
        row, _ = self.store.register_or_invalidate_ticket(
            run_id=rid,
            ticket_id=tid,
            scope_path="root",
            role=slot,
            instance_key=None,
            kind="role",
            reworkable=True,
            owner_loop_key="root/converge:main",
            input_digest=inp_digest,
            input_lineage=[],
            payload={"args": [inp_digest], "kwargs": {}},
        )
        tk = self.store.get_ticket(rid, tid)
        if tk is None or tk["state"] != "pending":
            return
        rev = int(tk["current_rev"])
        if not self.store.claim_ticket_for_execution(rid, tid, rev):
            return

        # Publish a real CAS artifact and commit a real Git tree on half the settlements.
        art = self.blobs.put_json({"run": rid, "ticket": tid, "rev": rev, "v": self.rng.randint(1, 99)}, name="out")
        git_doc = None
        if self.rng.random() < 0.5:
            ws_tmp = self.blobs.root.parent / f"ws_{uuid4().hex[:8]}"
            ws_tmp.mkdir(parents=True, exist_ok=True)
            (ws_tmp / f"{slot}.txt").write_text(f"{rid}:{tid}:v{rev}\n", encoding="utf-8")
            commit_ref = self.git.import_directory(
                ws_tmp,
                parent_sha=self.base_commit.head_sha,
                ref_name=f"refs/sdk/tickets/{rid}/{slot}/v{rev}",
            )
            git_doc = commit_ref.to_dict()

        snap = self.store.settle_ticket(
            run_id=rid,
            ticket_id=tid,
            rev=rev,
            role=slot,
            instance_key=None,
            input_digest=tk["input_digest"],
            input_lineage=tk["input_lineage"],
            data={"rev": rev, "slot": slot},
            artifacts={"out": art.to_dict()},
            git_commit=git_doc,
            session_id=f"sess:{rid}:{slot}",
            invocation_id=f"inv:{uuid4().hex[:8]}",
        )
        # Idempotent replay of identical snapshot must return identical data.
        replay = self.store.settle_ticket(
            run_id=rid,
            ticket_id=tid,
            rev=rev,
            role=slot,
            instance_key=None,
            input_digest=tk["input_digest"],
            input_lineage=tk["input_lineage"],
            data={"rev": rev, "slot": slot},
            artifacts={"out": art.to_dict()},
            git_commit=git_doc,
            session_id=f"sess:{rid}:{slot}",
            invocation_id=snap["invocation_id"],
        )
        assert replay == snap

    def rule_open_or_release_wait(self) -> None:
        rid = self._pick_run()
        if rid is None:
            return
        run = self.store.get_run(rid)
        wkey = f"gate_{self.rng.randint(1, 2)}"
        if run["status"] == "running" and self.rng.random() < 0.5:
            self.store.open_wait(rid, wkey, payload={"ts": len(self.history)})
        else:
            self.store.release_wait(rid, wkey, payload={"approved": True})

    def rule_effect_lifecycle(self) -> None:
        rid = self._pick_run()
        if rid is None:
            return
        ekey = f"root:eff_{self.rng.randint(1, 3)}"
        pair = (rid, ekey)
        owner = uuid4().hex
        try:
            st, val = self.store.claim_effect(rid, ekey, owner)
        except ContractError:
            # Previously recorded permanent effect failure must stay deterministic.
            return
        if st == "completed":
            assert val == self.settled_effects[pair]
            return
        if st == "claimed":
            self.effect_owners[pair] = owner
            if self.rng.random() < 0.25:
                # Leave claimed/pending to simulate interrupted effect awaiting reconciliation!
                return
            eff_owner = owner
        else:
            eff_owner = str(val)

        if self.rng.random() < 0.8:
            res_val = {"paid": self.rng.randint(1, 100), "key": ekey}
            out = self.store.finish_effect(rid, ekey, RecoveryOutcome("succeeded", res_val), owner=eff_owner)
            assert out == res_val
            self.settled_effects[pair] = res_val
            self.effect_owners.pop(pair, None)
        else:
            self.store.finish_effect(rid, ekey, RecoveryOutcome("failed", error="declined"), owner=eff_owner)
            self.effect_owners.pop(pair, None)

    def rule_converge_decision(self) -> None:
        rid = self._pick_run()
        if rid is None or self.store.get_run(rid)["status"] != "running":
            return
        settled = [t for t in self.store.list_tickets(rid) if t["state"] == "settled" and t["reworkable"]]
        if not settled:
            return
        target = self.rng.choice(settled)
        loop_key = "root/converge:main"
        loop = self.store.get_or_create_loop(rid, loop_key, max_rounds=5)
        if loop["state"] != "active":
            return
        dkey = f"dec:{rid}:{len(self.history)}"
        choice = self.rng.choice(("rework", "waive", "ok"))
        if choice == "rework":
            dec = Decision.rework(target["ticket_id"], instructions="refine")
        elif choice == "waive":
            dec = Decision.waive(target=target["ticket_id"], fallback_data={"waived_fallback": True})
        else:
            dec = Decision.ok("converged")
        apply_unified_decision(
            self.store,
            run_id=rid,
            decision_key=dkey,
            source_kind="converge",
            decision=dec,
            loop_key=loop_key,
            round_num=int(loop["current_round"]),
            reviewer_ticket_id=target["ticket_id"],
            allowed_target_ids=[target["ticket_id"]],
        )

    def rule_cancel_or_reopen_run(self) -> None:
        rid = self._pick_run()
        if rid is None:
            return
        run = self.store.get_run(rid)
        if run["status"] in ("running", "waiting", "failed", "parked_action_required") and self.rng.random() < 0.6:
            self.store.cancel_run(rid, reason="stateful_cancel")
        elif run["status"] in ("cancelled", "failed", "parked_action_required"):
            self.store._reopen(
                rid,
                reason="stateful_reopen",
                request_obj=run["request"],
                reset_stage=None,
                allow_cancelled=True,
                release_open_waits=True,
            )
        elif run["status"] == "running" and self.rng.random() < 0.25:
            self.store.update_run_status(rid, "succeeded", result={"ok": True})

    def rule_mailbox_invoke_and_notification(self) -> None:
        rid = self._pick_run() or "run-default"
        now = time.time()
        role = self.rng.choice(("worker", "guard_role"))
        policy = "replace_pending" if role == "worker" else "reject"
        try:
            with self.db.begin() as conn:
                validate_and_prepare_invoke_tx(
                    self.fake_app, conn, role=role, parent_invocation_id=None, mb_policy=policy, now=now
                )
                conn.execute(
                    sa.insert(sdk_invocations).values(
                        application_key="stateful",
                        invocation_id=f"inv-{uuid4().hex[:10]}",
                        run_id=rid,
                        agent=role,
                        state="queued",
                        input_json={"step": len(self.history)},
                        artifacts_json={},
                        metadata_json={},
                        cancel_requested=0,
                        deadline=now + 60.0,
                        created_at=now,
                        updated_at=now,
                    )
                )
        except WorkspaceBusyError:
            pass

        if rid in self.runs:
            mid = f"m-{len(self.history)}-{uuid4().hex[:6]}"
            with self.db.begin() as conn:
                conn.execute(
                    sa.insert(sdk_mailbox).values(
                        msg_id=mid,
                        target_key="stall_notification",
                        run_id=rid,
                        invocation_id="inv-m",
                        payload_json={"step": len(self.history)},
                        state="pending",
                        created_at=now,
                    )
                )
            self.store.deliver_notifications(
                rid,
                lambda msg_id, body: self.delivered_mail.__setitem__(msg_id, body),
                with_message_id=True,
            )

    def rule_budget_charge_and_refund(self) -> None:
        if not self.budget_scopes:
            return
        scope = self.rng.choice(self.budget_scopes)
        tok = self.rng.randint(10, 65)
        try:
            self.ledger.charge(scope, tokens=tok, model_turns=1)
            if self.rng.random() < 0.35:
                self.ledger.refund(scope, tokens=tok // 2)
        except BudgetError:
            pass

    def rule_gc_blobs(self) -> None:
        # Exercise offline maintenance GC with an unreferenced decoy blob to verify settled snapshots never break I3.
        decoy = self.blobs.put_text(f"decoy-{len(self.history)}-{uuid4().hex}", name="decoy")
        with self.blobs.offline_maintenance():
            live = self.store.live_blob_digests()
            assert decoy.sha256 not in live
            self.blobs.gc(live)
        assert not self.blobs.exists(decoy.sha256)

    def run_steps(self, num_steps: int) -> None:
        rules = (
            self.rule_create_run,
            self.rule_register_and_settle_ticket,
            self.rule_register_and_settle_ticket,
            self.rule_open_or_release_wait,
            self.rule_effect_lifecycle,
            self.rule_converge_decision,
            self.rule_cancel_or_reopen_run,
            self.rule_mailbox_invoke_and_notification,
            self.rule_budget_charge_and_refund,
            self.rule_gc_blobs,
        )
        self.rule_create_run()
        self.history.append("0:rule_create_run")
        assert_sdk_invariants(self.db, blobs=self.blobs, git=self.git, app=self.fake_app)

        for idx in range(1, num_steps + 1):
            rule = self.rng.choice(rules)
            self.history.append(f"{idx}:{rule.__name__}")
            try:
                rule()
                assert_sdk_invariants(self.db, blobs=self.blobs, git=self.git, app=self.fake_app)
            except BaseException as exc:
                trace = " -> ".join(self.history[-15:])
                raise AssertionError(
                    f"Stateful model check failed at step {idx} (seed={self.seed}, backend={self.db.target.backend}): "
                    f"{exc}\nRecent trace: {trace}"
                ) from exc


_DEFAULT_SEEDS = tuple(
    int(s) for s in os.environ.get("DISPATCHER_STATEFUL_SEEDS", "17,42,109").split(",") if s.strip()
)
_DEFAULT_STEPS = int(os.environ.get("DISPATCHER_STATEFUL_STEPS", "45"))


@pytest.mark.parametrize("seed", _DEFAULT_SEEDS)
def test_stateful_random_transitions_preserve_all_sdk_invariants(
    dual_backend_db: DatabaseManager, tmp_path: Path, seed: int
) -> None:
    machine = SDKStatefulModelMachine(dual_backend_db, tmp_path / f"m_{seed}", seed=seed)
    machine.run_steps(_DEFAULT_STEPS)
