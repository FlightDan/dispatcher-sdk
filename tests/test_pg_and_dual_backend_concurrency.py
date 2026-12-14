"""Dual-backend (SQLite + real PostgreSQL) concurrency, lock-order, and conservation tests."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import random
import threading
import time
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import pytest
import sqlalchemy as sa

from _concurrency_harness import StepGate, assert_sdk_invariants
from dispatcher_sdk import (
    BlobStore,
    BudgetError,
    ContractError,
    WorkspaceBusyError,
)
from dispatcher_sdk.agents._execution_owner import invocation_execution_owner, recovery_can_claim
from dispatcher_sdk.agents._lifecycle import persist_state_triggers, validate_and_prepare_invoke_tx
from dispatcher_sdk.agents.permissions import PermissionJournal
from dispatcher_sdk.core._tables import sdk_invocations, sdk_mailbox, state_trigger_outbox
from dispatcher_sdk.core.budget import BudgetLedger, BudgetSpec
from dispatcher_sdk.core.db import DatabaseManager
from dispatcher_sdk.workflows.store import WorkflowStore


def test_dual_backend_budget_tree_conservation_under_contention(dual_backend_db: DatabaseManager) -> None:
    """Concurrent multi-scope initialize/charge/refund must never deadlock or violate conservation."""
    db = dual_backend_db
    ledger = BudgetLedger(db)
    root_id = f"root:{uuid4().hex[:8]}"
    ledger.initialize_scope(
        scope_id=root_id,
        root_run_id=root_id,
        configured=BudgetSpec(tokens=5000, model_turns=500, agent_calls=500),
    )
    stages = [f"{root_id}:stage:{idx}" for idx in range(3)]
    for stg in stages:
        ledger.initialize_scope(
            scope_id=stg,
            root_run_id=root_id,
            parent_scope_id=root_id,
            configured=BudgetSpec(tokens=2500, model_turns=250, agent_calls=250),
        )

    settled_lock = threading.Lock()
    net_expected = {"tokens": 0, "model_turns": 0, "agent_calls": 0}
    start_bar = threading.Barrier(6)

    def _worker(worker_idx: int) -> None:
        rng = random.Random(1000 + worker_idx)
        start_bar.wait(10.0)
        for step_idx in range(12):
            stage_id = stages[(worker_idx + step_idx) % len(stages)]
            leaf_id = f"{stage_id}:leaf:{worker_idx}:{step_idx}"
            tok = rng.randint(5, 40)
            turns = rng.randint(1, 3)
            # Exercise the exact F06 outer-transaction multi-ledger pattern on both SQLite and PG.
            with db.begin() as conn:
                if conn.dialect.name == "postgresql":
                    conn.exec_driver_sql("SET LOCAL lock_timeout = '5s'")
                ledger.initialize_scope(
                    scope_id=leaf_id,
                    root_run_id=root_id,
                    parent_scope_id=stage_id,
                    configured=BudgetSpec(tokens=50, model_turns=10, agent_calls=10),
                    conn=conn,
                )
                ledger.charge(stage_id, agent_calls=1, conn=conn)
            with settled_lock:
                net_expected["agent_calls"] += 1

            try:
                ledger.charge(leaf_id, tokens=tok, model_turns=turns)
            except BudgetError:
                continue

            if step_idx % 3 == 0:
                ref_tok = tok // 2
                ledger.refund(leaf_id, tokens=ref_tok, model_turns=1)
                with settled_lock:
                    net_expected["tokens"] += tok - ref_tok
                    net_expected["model_turns"] += turns - 1
            else:
                with settled_lock:
                    net_expected["tokens"] += tok
                    net_expected["model_turns"] += turns

            # Attempting an over-limit charge must roll back cleanly without partial ancestor drift.
            with pytest.raises(BudgetError):
                ledger.charge(leaf_id, tokens=10_000)

    with ThreadPoolExecutor(max_workers=6) as pool:
        futs = [pool.submit(_worker, idx) for idx in range(6)]
        for fut in futs:
            fut.result(timeout=30.0)

    root_used = ledger.snapshot(root_id)["used"]
    assert root_used["tokens"] == net_expected["tokens"]
    assert root_used["model_turns"] == net_expected["model_turns"]
    assert root_used["agent_calls"] == net_expected["agent_calls"]

    stage_sums = {"tokens": 0, "model_turns": 0, "agent_calls": 0}
    for stg in stages:
        su = ledger.snapshot(stg)["used"]
        for k in stage_sums:
            stage_sums[k] += int(su[k])
    assert stage_sums == net_expected
    assert_sdk_invariants(db)


def test_dual_backend_execution_owner_contention_and_release(dual_backend_db: DatabaseManager) -> None:
    """Verify advisory-lock (PG) and lease-table (SQLite) execution ownership mutual exclusion."""
    db = dual_backend_db
    inv_id = f"inv-own-{uuid4().hex[:10]}"
    gate = StepGate(default_timeout=10.0)

    def _holder() -> str:
        with invocation_execution_owner(db, inv_id):
            gate.mark("acquired")
            gate.wait("release")
            return "released_cleanly"

    with ThreadPoolExecutor(max_workers=4) as pool:
        holder_fut = pool.submit(_holder)
        gate.wait("acquired")

        # Concurrent contenders must fail fast with WorkspaceBusyError.
        def _contend() -> bool:
            try:
                with invocation_execution_owner(db, inv_id):
                    return True
            except WorkspaceBusyError:
                return False

        contenders = [pool.submit(_contend) for _ in range(3)]
        assert [f.result(timeout=5.0) for f in contenders] == [False, False, False]

        # Startup recovery must NOT claim while live owner holds the execution lock.
        with db.begin() as conn:
            assert recovery_can_claim(conn, inv_id) is False

        gate.mark("release")
        assert holder_fut.result(timeout=5.0) == "released_cleanly"

    # Once released, both recovery_can_claim and successor owner succeed.
    with db.begin() as conn:
        assert recovery_can_claim(conn, inv_id) is True
    with invocation_execution_owner(db, inv_id):
        pass
    assert_sdk_invariants(db)


def test_dual_backend_mailbox_delivery_exactly_once_and_crash_redelivery(
    dual_backend_db: DatabaseManager, tmp_path
) -> None:
    """Multiple WorkflowStores racing on sdk_mailbox deliver each notification once and recover failures."""
    db = dual_backend_db
    blobs = BlobStore(tmp_path / f"blobs_{db.target.backend}")
    store_a = WorkflowStore(db)
    store_b = WorkflowStore(db)
    run_id = "r-mailbox-race"
    store_a.create_or_get_run(run_id, "wf_mail", None)

    total_msgs = 16
    now = time.time()
    with db.begin() as conn:
        for idx in range(total_msgs):
            if idx % 4 == 0:
                art = blobs.put_json({"seq": idx, "large": "x" * 256}, name=f"mail_{idx}")
                payload: Any = {"_sdk_blob": art.to_dict()}
            else:
                payload = {"seq": idx}
            conn.execute(
                sa.insert(sdk_mailbox).values(
                    msg_id=f"msg-{idx:02d}",
                    target_key="stall_notification",
                    run_id=run_id,
                    invocation_id=f"inv-{idx:02d}",
                    payload_json=payload,
                    state="pending",
                    created_at=now + idx * 0.001,
                )
            )

    lock = threading.Lock()
    delivered_by_id: dict[str, list[int]] = {}
    injected_failures: set[str] = set()
    bar = threading.Barrier(4)

    def _consumer_worker(worker_idx: int) -> int:
        store = store_a if worker_idx % 2 == 0 else store_b
        bar.wait(10.0)
        count = 0

        def _cb(msg_id: str, body: dict[str, Any]) -> None:
            with lock:
                # Inject a transient failure once on two messages to verify claim reset & redelivery.
                if msg_id in ("msg-03", "msg-11") and msg_id not in injected_failures:
                    injected_failures.add(msg_id)
                    raise RuntimeError(f"simulated consumer failure for {msg_id}")
                delivered_by_id.setdefault(msg_id, []).append(int(body["seq"]))

        for _ in range(3):
            count += store.deliver_notifications(
                run_id, _cb, blobs=blobs, limit=8, with_message_id=True
            )
        return count

    with ThreadPoolExecutor(max_workers=4) as pool:
        futs = [pool.submit(_consumer_worker, i) for i in range(4)]
        totals = [f.result(timeout=20.0) for f in futs]

    assert sum(totals) == total_msgs
    assert len(delivered_by_id) == total_msgs
    for idx in range(total_msgs):
        mid = f"msg-{idx:02d}"
        assert delivered_by_id[mid] == [idx], f"expected single successful delivery for {mid}, got {delivered_by_id[mid]}"
    assert injected_failures == {"msg-03", "msg-11"}
    assert_sdk_invariants(db, blobs=blobs)


def test_dual_backend_mailbox_policies_and_outbox_atomicity(dual_backend_db: DatabaseManager) -> None:
    """High-contention reject & replace_pending enforce role serialization and 1-to-1 outbox rows."""
    db = dual_backend_db
    fake_app = SimpleNamespace(
        db=db,
        permissions=PermissionJournal(db),
        application_key="app-mb",
        _agents={
            "singleton": {"mailbox": {"policy": "reject"}},
            "replaceable": {"mailbox": {"policy": "replace_pending"}},
            "watcher": {
                "lifetime": "service",
                "trigger": {"mode": "state", "events": ["replaceable.cancelled"], "session_key": "watch"},
            },
        },
        _triggers_paused=False,
        _closed=False,
    )
    with db.begin() as conn:
        fake_app.permissions.assert_allowed_in_tx(conn, "singleton")
        fake_app.permissions.assert_allowed_in_tx(conn, "replaceable")

    # 1. 6 concurrent writers racing on an initially empty `reject` role: exactly 1 must win.
    reject_bar = threading.Barrier(6)

    def _try_reject(_idx: int) -> str:
        reject_bar.wait(10.0)
        try:
            with db.begin() as conn:
                if conn.dialect.name == "postgresql":
                    conn.exec_driver_sql("SET LOCAL lock_timeout = '5s'")
                now = time.time()
                validate_and_prepare_invoke_tx(
                    fake_app, conn, role="singleton", parent_invocation_id=None, mb_policy="reject", now=now
                )
                conn.execute(
                    sa.insert(sdk_invocations).values(
                        application_key="app-mb",
                        invocation_id=f"s-{uuid4().hex[:10]}",
                        run_id="r-mb",
                        agent="singleton",
                        state="queued",
                        input_json="null",
                        artifacts_json={},
                        metadata_json={},
                        cancel_requested=0,
                        deadline=now + 30.0,
                        created_at=now,
                        updated_at=now,
                    )
                )
            return "accepted"
        except WorkspaceBusyError:
            return "rejected"

    with ThreadPoolExecutor(max_workers=6) as pool:
        futs_rej = [pool.submit(_try_reject, i) for i in range(6)]
        outcomes = [f.result(timeout=15.0) for f in futs_rej]
    assert outcomes.count("accepted") == 1
    assert outcomes.count("rejected") == 5

    # 2. 8 concurrent writers racing `replace_pending`: exactly 1 queued survives, 7 cancelled, 7 outbox rows.
    replace_bar = threading.Barrier(8)

    def _submit_replace(idx: int) -> str:
        replace_bar.wait(10.0)
        iid = f"rep-{idx}-{uuid4().hex[:8]}"
        with db.begin() as conn:
            if conn.dialect.name == "postgresql":
                conn.exec_driver_sql("SET LOCAL lock_timeout = '5s'")
            now = time.time()
            validate_and_prepare_invoke_tx(
                fake_app, conn, role="replaceable", parent_invocation_id=None, mb_policy="replace_pending", now=now
            )
            conn.execute(
                sa.insert(sdk_invocations).values(
                    application_key="app-mb",
                    invocation_id=iid,
                    run_id="r-mb",
                    agent="replaceable",
                    state="queued",
                    input_json=str(idx),
                    artifacts_json={},
                    metadata_json={},
                    cancel_requested=0,
                    deadline=now + 30.0,
                    created_at=now,
                    updated_at=now,
                )
            )
        return iid

    with ThreadPoolExecutor(max_workers=8) as pool:
        futs_rep = [pool.submit(_submit_replace, i) for i in range(8)]
        submitted = [f.result(timeout=15.0) for f in futs_rep]

    with db.connect() as conn:
        rep_rows = conn.execute(
            sa.select(sdk_invocations.c.invocation_id, sdk_invocations.c.state).where(
                sdk_invocations.c.agent == "replaceable"
            )
        ).all()
        outbox_rows = conn.execute(sa.select(state_trigger_outbox.c.source_invocation_id)).scalars().all()

    assert len(rep_rows) == len(submitted) == 8
    queued = [r[0] for r in rep_rows if r[1] == "queued"]
    cancelled = [r[0] for r in rep_rows if r[1] == "cancelled"]
    assert len(queued) == 1 and len(cancelled) == 7
    assert set(outbox_rows) == set(cancelled)
    assert_sdk_invariants(db, app=fake_app)


def test_dual_backend_workflow_wait_cancel_reopen_settle_races(dual_backend_db: DatabaseManager) -> None:
    """Concurrent WorkflowStore control and settlement operations preserve I1-I5 invariants."""
    db = dual_backend_db
    store_1 = WorkflowStore(db)
    store_2 = WorkflowStore(db)
    run_id = "r-wf-race"
    store_1.create_or_get_run(run_id, "wf_race", {"x": 1})
    t_row, _ = store_1.register_or_invalidate_ticket(
        run_id=run_id,
        ticket_id="root/step_a",
        scope_path="root",
        role="step_a",
        instance_key=None,
        kind="step",
        reworkable=True,
        owner_loop_key=None,
        input_digest="in-1",
        input_lineage=[],
        payload={"args": [], "kwargs": {}},
    )
    assert store_1.claim_ticket_for_execution(run_id, t_row["ticket_id"], 1)
    store_1.open_wait(run_id, "human_gate", payload={"ask": True})

    # Race 1: settle_ticket vs cancel_run across two Store instances
    bar = threading.Barrier(2)

    def _do_settle() -> str:
        bar.wait(10.0)
        try:
            store_1.settle_ticket(
                run_id=run_id,
                ticket_id="root/step_a",
                rev=1,
                role="step_a",
                instance_key=None,
                input_digest="in-1",
                input_lineage=[],
                data={"done": 1},
                artifacts={},
                git_commit=None,
                session_id=None,
                invocation_id="inv-a1",
            )
            return "settled"
        except Exception:
            return "cancelled_blocked_settle"

    def _do_cancel() -> str:
        bar.wait(10.0)
        res = store_2.cancel_run(run_id, reason="race_cancel")
        return str(res["status"])

    with ThreadPoolExecutor(max_workers=2) as pool:
        f_s = pool.submit(_do_settle)
        f_c = pool.submit(_do_cancel)
        s_out, c_out = f_s.result(timeout=15.0), f_c.result(timeout=15.0)

    assert c_out == "cancelled"
    assert s_out in ("settled", "cancelled_blocked_settle")
    assert_sdk_invariants(db)

    # Reopen from cancelled into epoch 1, verify subsequent settle succeeds cleanly and conflicting replay fails.
    reopened = store_1._reopen(
        run_id,
        reason="resume_after_cancel",
        request_obj=store_1.get_run(run_id)["request"],
        reset_stage=None,
        allow_cancelled=True,
        release_open_waits=True,
    )
    assert reopened["status"] == "running"
    assert store_1.get_reopen_epoch(run_id) == 1
    tk = store_1.get_ticket(run_id, "root/step_a")
    assert tk is not None
    if tk["state"] == "pending":
        rev = int(tk["current_rev"])
        assert store_1.claim_ticket_for_execution(run_id, "root/step_a", rev)
        snap = store_1.settle_ticket(
            run_id=run_id,
            ticket_id="root/step_a",
            rev=rev,
            role="step_a",
            instance_key=None,
            input_digest=tk["input_digest"],
            input_lineage=tk["input_lineage"],
            data={"done": 2},
            artifacts={},
            git_commit=None,
            session_id=None,
            invocation_id="inv-a2",
        )
        assert snap["data"] == {"done": 2}
        with pytest.raises(ContractError):
            store_2.settle_ticket(
                run_id=run_id,
                ticket_id="root/step_a",
                rev=rev,
                role="step_a",
                instance_key=None,
                input_digest=tk["input_digest"],
                input_lineage=tk["input_lineage"],
                data={"done": 999},
                artifacts={},
                git_commit=None,
                session_id=None,
                invocation_id="inv-a2",
            )
    store_1.update_run_status(run_id, "succeeded", result={"final": True})
    assert_sdk_invariants(db)
