"""Cross-process recovery of an interrupted split-store adoption.

The fixture creates an unmanaged Run through SDK operations and uses a
simulated host attestation. It does not establish real writer isolation.
"""
from dataclasses import replace
import multiprocessing
import json
import os
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import ExecutionCommandV2, RetryPolicy, SQLiteKernel
from dispatcher_sdk.execution_kernel.errors import CASConflictError, EffectRecoveryRequiredError, StorageIsolationError
from dispatcher_sdk.orchestrator import OrchestrationError, Orchestrator


class _WorkerVerifier:
    def __init__(self, expiry, admission):
        self.expiry = expiry
        self.admission = admission

    def __call__(self, credential):
        if credential != "resumed":
            raise ValueError("unexpected worker credential")
        return {"principal": "resumed", "expires_at": self.expiry,
                "permissions": [("legacy", "kernel:" + p) for p in
                                ("worker", "claim", "submit", "start", "budget", "work")],
                "run_id": "legacy", "generation": 1, "control_epoch": 4, **self.admission}


def _handler(payload, context):
    return {"execution_id": context.lease.execution_id, "attempt": context.lease.attempt,
            "fence": context.lease.fence, "pid": os.getpid()}


def _adopt_in_process(orchestrator_path, kernel_path, manifest, crash, results, *, source_revision=0):
    expiry = manifest["isolation_expires_at"]

    def kernel_authority(credential):
        if credential == "adoption":
            return {"principal": "host", "expires_at": expiry,
                    "permissions": [("legacy", "kernel:import_legacy")], "adoption": manifest}
        return {"principal": "worker", "expires_at": expiry,
                "permissions": [("legacy", "kernel:worker")], "run_id": "legacy",
                "generation": 0, "control_epoch": 0}

    kernel = SQLiteKernel(kernel_path, authority_verifier=kernel_authority)
    sdk = Orchestrator(orchestrator_path, kernel, control_verifier=lambda _: {
        "principal": "operator", "permissions": [("legacy", "adopt_legacy")]})
    if crash:
        def failpoint(stage):
            if stage == "after_kernel_legacy_import":
                os._exit(73)
        sdk._failpoint = failpoint
    result = sdk.adopt_legacy_page(manifest, expected_run_revision=source_revision, credential="operator",
                                   adoption_credential="adoption", worker_credential="worker")
    results.put((result["phase"], result["receipt"]["activation"]))
    kernel.close()


def _revise_in_process(orchestrator_path, kernel_path, manifest, phase, results, *, source_revision=0):
    expiry = manifest["isolation_expires_at"]
    def authority(credential):
        if credential == "adoption":
            return {"principal": "host", "expires_at": expiry, "permissions": [("legacy", "kernel:import_legacy")], "adoption": manifest}
        if credential == "expired":
            return {"principal": "host", "expires_at": 1, "permissions": [("legacy", "kernel:import_legacy")], "adoption": manifest}
        if credential in ("changed", "revoked", "wrong-store"):
            altered = dict(manifest)
            altered.update({"changed": {"membership_source": "different"}, "revoked": {"isolation_held": False},
                            "wrong-store": {"orchestrator_incarnation": "different"}}[credential])
            return {"principal": "host", "expires_at": expiry, "permissions": [("legacy", "kernel:import_legacy")], "adoption": altered}
        return {"principal": "manager", "expires_at": expiry, "permissions": [("legacy", "kernel:pause")]}
    kernel = SQLiteKernel(kernel_path, authority_verifier=authority, worker_credential="manager")
    sdk = Orchestrator(orchestrator_path, kernel, control_verifier=lambda _: {"principal": "operator", "permissions": [("legacy", "pause"), ("legacy", "commit_revision")]})
    operation = sdk.begin_adopted_cross_store_pause("adopt", credential="operator")
    if operation["max_claims"] != manifest["max_claims"]:
        raise AssertionError("control operation changed the adopted claim limit")
    if phase == "barrier":
        for rejected in ("expired", "changed", "revoked", "wrong-store"):
            try:
                sdk.advance_cross_store_pause("adopt", credential="operator", adoption_credential=rejected)
            except StorageIsolationError:
                pass
            else:
                raise AssertionError("invalid host authority was accepted: " + rejected)
            if kernel.get_run_control("legacy")["state"] != "paused":
                raise AssertionError("rejected host authority changed Kernel admission")
        def crash_after_barrier(stage):
            if stage == "after_kernel_pause_barrier":
                os._exit(74)
        sdk._failpoint = crash_after_barrier
    sdk.advance_cross_store_pause("adopt", credential="operator", adoption_credential="adoption")
    sdk.complete_cross_store_pause_participant("adopt", credential="operator")
    while not sdk.capture_cross_store_pause_page("adopt", credential="operator")["capture_complete"]:
        pass
    sdk.prepare_cross_store_pause("adopt", credential="operator")
    read_gate = kernel.get_run_control
    concurrent_finalized = []

    def finalize_before_gate_read(run_id):
        with patch.object(kernel, "get_run_control", read_gate):
            concurrent_finalized.append(sdk.finalize_cross_store_pause("adopt", credential="operator"))
        return read_gate(run_id)

    with patch.object(kernel, "get_run_control", finalize_before_gate_read):
        finalized = sdk.finalize_cross_store_pause("adopt", credential="operator")
    replayed = sdk.finalize_cross_store_pause("adopt", credential="operator")
    if (concurrent_finalized != [finalized] or finalized != replayed
            or finalized["max_claims"] != manifest["max_claims"]):
        raise AssertionError("finalized pause replay changed the receipt or claim limit")
    decision = sdk.commit_cross_store_revision("adopt", request_id="revision", credential="operator",
        expected_run_revision=source_revision, expected_control_epoch=2, expected_generation=0,
        deployment={"handler": "v2"}, revision={"v": 2}, migration_version="m1",
        application_projection_version="p1", migrate=lambda state, revision: dict(state, revision=revision["v"]))
    results.put((decision["target_generation"], decision["target_application_state"]))
    kernel.close()


def _activate_in_process(orchestrator_path, kernel_path, manifest, results, *, source_revision=0):
    expiry = manifest["isolation_expires_at"]
    envelope, activation, lease, budget, resume, admission, declaration = {}, {}, {}, {}, {}, {}, {}
    def authority(credential):
        permissions = {"decision": ("install_revision", "decision", envelope),
                       "activation": ("activate_revision", "activation", activation),
                       "budget": ("manage_budget", "budget_policy", budget),
                       "declare": ("declare_budget", "budget_declaration", declaration),
                       "resume": ("resume", "resume", resume)}
        if credential in permissions:
            permission, key, value = permissions[credential]
            return {"principal": "manager", "expires_at": expiry, "permissions": [("legacy", "kernel:" + permission)], key: dict(value)}
        if credential == "next":
            return {"principal": "next", "expires_at": expiry, "permissions": [("legacy", "kernel:worker")],
                    "run_id": "legacy", "generation": 1, "control_epoch": 3}
        if credential == "resumed":
            return {"principal": "resumed", "expires_at": expiry,
                    "permissions": [("legacy", "kernel:" + p) for p in ("worker", "claim", "submit", "start", "work")],
                    "run_id": "legacy", "generation": 1, "control_epoch": 4, **admission}
        raise ValueError("unexpected credential")
    kernel = SQLiteKernel(kernel_path, authority_verifier=authority)
    sdk = Orchestrator(orchestrator_path, kernel,
        control_verifier=lambda _: {"principal": "operator", "permissions": [("legacy", p) for p in ("install_revision", "activate_revision", "resume")]},
        control_lease_verifier=lambda _: dict(lease))
    with sdk._transaction() as db:
        operation = dict(db.execute("SELECT * FROM sdk_control_operations WHERE operation_id='adopt'").fetchone())
        decision = dict(db.execute("SELECT * FROM sdk_revision_decisions WHERE operation_id='adopt'").fetchone())
    envelope.update(decision_id="adopt", operation_id="adopt", barrier_operation_id="adopt", run_id="legacy",
        orchestrator_store_id=operation["orchestrator_store_id"], orchestrator_incarnation=operation["orchestrator_incarnation"],
        kernel_store_id=operation["kernel_store_id"], source_revision=source_revision, source_generation=0, source_control_epoch=2,
        target_generation=1, deployment={"handler": "v2"}, revision={"v": 2},
        source_application_state=json.loads(decision["source_application_state"]),
        target_application_state=json.loads(decision["target_application_state"]), content_pages={},
        migration_version="m1", application_projection_version="p1")
    installed = sdk.install_cross_store_revision("adopt", credential="operator", decision_credential="decision", worker_credential="next")
    projection = sdk.install_cross_store_projection("adopt", credential="operator")
    lease.update(operation_id="activate", run_id="legacy", kernel_store_id=operation["kernel_store_id"],
        orchestrator_store_id=operation["orchestrator_store_id"], orchestrator_incarnation=operation["orchestrator_incarnation"],
        lease_id="host-lease", lease_fence=1, expires_at=expiry, held=True, scope="resume_cancel_revoke_through_commit")
    activation.update(operation_id="activate", run_id="legacy", decision_id="adopt", barrier_operation_id="adopt",
        completion_operation_id="adopt:local-paused", kernel_store_id=operation["kernel_store_id"],
        orchestrator_store_id=operation["orchestrator_store_id"], orchestrator_incarnation=operation["orchestrator_incarnation"],
        generation=1, expected_control_epoch=3, orchestrator_install_receipt=json.loads(projection["orchestrator_install_receipt"]),
        kernel_install_receipt=json.loads(installed["kernel_install_receipt"]), lease_id="host-lease", lease_fence=1,
        lease_expires_at=expiry, lease_held=True)
    activated = sdk.activate_cross_store_revision("adopt", operation_id="activate", credential="operator",
        lease_credential="lease", activation_credential="activation")
    if kernel.get_run_control("legacy")["state"] != "paused" or sdk.get_managed_control("legacy")["control_state"] != "paused":
        raise AssertionError("activation opened admission")
    lease["operation_id"] = "adopt"
    budget.update(policy_id="budget", decision_id="adopt", run_id="legacy", generation=1,
        kernel_store_id=operation["kernel_store_id"], orchestrator_store_id=operation["orchestrator_store_id"],
        orchestrator_incarnation=operation["orchestrator_incarnation"], scopes=[{"owner": "app", "unit": "token", "source_id": "ledger"}])
    sdk.install_cross_store_budget_policy("adopt", policy=budget, credential="operator", lease_credential="lease", policy_credential="budget")
    lease["operation_id"] = "resume"
    resume.update(operation_id="resume", run_id="legacy", decision_id="adopt", barrier_operation_id="adopt",
        completion_operation_id="adopt:local-paused", activation_operation_id="activate", activation_receipt=json.loads(activated["kernel_receipt"]),
        kernel_store_id=operation["kernel_store_id"], orchestrator_store_id=operation["orchestrator_store_id"],
        orchestrator_incarnation=operation["orchestrator_incarnation"], generation=1, expected_control_epoch=3, target_control_epoch=4,
        orchestrator_install_receipt=json.loads(projection["orchestrator_install_receipt"]), kernel_install_receipt=json.loads(installed["kernel_install_receipt"]),
        lease_id="host-lease", lease_fence=1, lease_expires_at=expiry, lease_held=True)
    resumed = sdk.resume_cross_store_revision("activate", operation_id="resume", credential="operator", lease_credential="lease",
        resume_credential="resume", worker_credential="resumed")
    admission.update(control_lease={"held": True, "lease_id": "host-lease", "lease_fence": 1, "expires_at": expiry},
        global_admission={"open": True, "operation_id": "resume", "kernel_store_id": operation["kernel_store_id"],
            "orchestrator_store_id": operation["orchestrator_store_id"], "orchestrator_incarnation": operation["orchestrator_incarnation"],
            "orchestrator_receipt": json.loads(resumed["orchestrator_receipt"])})
    command = ExecutionCommandV2(execution_id="sdk-managed:legacy:new", idempotency_key="new-key", registry_revision="host-supplied",
        correlation_id="legacy", causation_id=None, handler_id="handler-v2", handler_contract_version=1,
        retry_policy=RetryPolicy(), timeout_seconds=5, payload={})
    declaration.update(run_id="legacy", generation=1, policy_id="budget", execution_id=command.execution_id,
        command=command.to_dict(), scopes=[], decision_id="adopt", kernel_store_id=operation["kernel_store_id"],
        orchestrator_store_id=operation["orchestrator_store_id"], orchestrator_incarnation=operation["orchestrator_incarnation"])
    kernel.declare_budget_dependencies("declare", expected_declaration=dict(declaration))
    worker = SQLiteKernel(kernel_path, authority_verifier=authority, worker_credential="resumed")
    worker.submit_managed(command, run_id="legacy", generation=1)
    claimed = worker.claim_and_start("worker", execution_id="sdk-managed:legacy:new")
    if claimed is None or claimed.execution_id != "sdk-managed:legacy:new":
        raise AssertionError("resumed execution was not claimed")
    if os.name == "nt":
        from dispatcher_sdk.execution_kernel._windows_runtime import invoke_windows_handler as invoke_handler
    else:
        from dispatcher_sdk.execution_kernel._process_runtime import invoke_process_handler as invoke_handler
    outcome = invoke_handler(db_path=kernel_path, handler=_handler, command=command, lease=claimed,
        now=None, start_timeout=10, budget_envelope=worker._prepare_handler_entry(claimed),
        authority_verifier=_WorkerVerifier(expiry, admission), worker_credential="resumed")
    if outcome.get("kind") != "ok" or outcome["value"] != {"execution_id": claimed.execution_id,
            "attempt": claimed.attempt, "fence": claimed.fence, "pid": outcome["value"]["pid"]}:
        raise AssertionError("handler execution failed: " + repr(outcome))
    if outcome["value"]["pid"] == os.getpid():
        raise AssertionError("handler did not enter a separate process")
    control = kernel.get_run_control("legacy")
    if sdk.get_managed_control("legacy")["max_claims"] != control["max_claims"]:
        raise AssertionError("Orchestrator changed the adopted claim limit")
    queued = replace(command, execution_id="sdk-managed:legacy:deadline", idempotency_key="deadline-key")
    declaration.update(execution_id=queued.execution_id, command=queued.to_dict())
    kernel.declare_budget_dependencies("declare", expected_declaration=dict(declaration))
    worker.submit_managed(queued, run_id="legacy", generation=1)
    before = worker.get(queued.execution_id)
    deadline = manifest["deadline_at"]
    clock = deadline - 10
    tentative_state = "running" if manifest["max_claims"] is None else "leased"

    def cross_during_precommit(credential):
        nonlocal clock
        state = late_worker._connection.execute(
            "SELECT state FROM kernel_executions WHERE execution_id=?", (queued.execution_id,),
        ).fetchone()[0]
        if state == tentative_state:
            clock = deadline
        return authority(credential)

    with SQLiteKernel(kernel_path, now=lambda: clock, authority_verifier=cross_during_precommit,
                      worker_credential="resumed") as late_worker:
        grant = late_worker.claim_and_start if tentative_state == "running" else late_worker.claim
        try:
            grant("worker", execution_id=queued.execution_id)
        except CASConflictError as error:
            if error._budget_deadline != {"source": "run", "deadline_at": deadline, "observed_at": deadline}:
                raise
        else:
            raise AssertionError("a claim committed after its verifier crossed the original Run deadline")
        if clock != deadline or late_worker.get(queued.execution_id) != before:
            raise AssertionError("the precommit deadline conflict changed execution custody")
    with SQLiteKernel(kernel_path, now=lambda: manifest["deadline_at"],
                      authority_verifier=authority, worker_credential="resumed") as expired_worker:
        if expired_worker.claim_and_start("worker", execution_id=queued.execution_id) is not None:
            raise AssertionError("the original Run deadline no longer excludes claims")
    if kernel.get_run_control("legacy") != control:
        raise AssertionError("a rejected claim changed the adopted budget")
    results.put((json.loads(activated["kernel_receipt"])["state"], json.loads(resumed["orchestrator_receipt"])["state"],
                 control["claims_used"], control["max_claims"], control["deadline_at"], sdk.get_run("legacy")["application_state"]))
    worker.close()
    kernel.close()


class SplitStoreProcessAdoptionTests(unittest.TestCase):
    def test_replay_after_controller_process_exits_between_participant_and_receipt(self):
        self._verify_split_store_adoption(max_claims=7)

    def test_unlimited_adoption_preserves_claim_count_deadline_and_unknown_effect(self):
        self._verify_split_store_adoption(max_claims=None)

    def _verify_split_store_adoption(self, max_claims):
        with tempfile.TemporaryDirectory() as directory:
            orchestrator_path = str(Path(directory) / "orchestrator.sqlite")
            kernel_path = str(Path(directory) / "kernel.sqlite")
            deadline = time.time() + 300
            kernel = SQLiteKernel(kernel_path)
            sdk = Orchestrator(orchestrator_path, kernel)
            command = ExecutionCommandV2(
                execution_id="legacy-execution", idempotency_key="legacy-key",
                registry_revision="host-supplied", correlation_id="legacy", causation_id=None,
                handler_id="handler", handler_contract_version=1, retry_policy=RetryPolicy(),
                timeout_seconds=1, payload={})
            kernel.submit(command)
            uncertain = ExecutionCommandV2(
                execution_id="legacy-uncertain", idempotency_key="legacy-uncertain-key",
                registry_revision="host-supplied", correlation_id="legacy", causation_id=None,
                handler_id="handler", handler_contract_version=1, retry_policy=RetryPolicy(),
                timeout_seconds=10, payload={})
            kernel.submit(uncertain)
            old_lease = kernel.claim_and_start("old-worker", execution_id="legacy-uncertain")
            kernel.prepare_effect(old_lease, effect_id="legacy-effect", name="external", request={})
            kernel.claim_effect(old_lease, "legacy-effect")
            with self.assertRaises(EffectRecoveryRequiredError):
                kernel.cancel("legacy-uncertain", expected_revision=kernel.get("legacy-uncertain").revision)
            old_execution = kernel.get("legacy-uncertain").to_dict()
            old_effect = kernel.get_effect("legacy-effect")
            # Keep the real creation and application-decision receipts. The
            # pending application state is revision 1, not a manually seeded
            # revision-0 row with no command history.
            sdk.create_run("legacy", command_id="create", definition={})
            sdk.apply_operations("legacy", command_id="waiting", expected_revision=0,
                operations=[], application_state={"wait": "pending"})
            retained_events = sdk.read_events("legacy")
            self.assertEqual([event["kind"] for event in retained_events],
                             ["run.created", "application.decided"])
            with sdk._transaction() as db:
                identity = db.execute("SELECT store_id,incarnation FROM sdk_storage_identity").fetchone()
            manifest = {"operation_id": "adopt", "run_id": "legacy",
                        "kernel_store_id": kernel.kernel_store_identity(),
                        "orchestrator_store_id": identity[0], "orchestrator_incarnation": identity[1],
                        "generation": 0, "membership": [
                            {"execution_id": "legacy-execution", "status": "accepted"},
                            {"execution_id": "legacy-uncertain", "status": "accepted"}],
                        "membership_source": "fixture", "membership_complete": True, "page_seq": 0,
                        "claims_used": 3, "claims_source": "fixture", "max_claims": max_claims,
                        "deadline_at": deadline, "isolation_lease_id": "fixture-lease",
                        "isolation_expires_at": deadline, "isolation_held": True}
            for unknown in (None, True, -1):
                with self.assertRaisesRegex(OrchestrationError, "claims_used"):
                    sdk.adopt_legacy_page({**manifest, "claims_used": unknown}, expected_run_revision=1,
                        credential="operator", adoption_credential="adoption", worker_credential="worker")
            kernel.close()
            context = multiprocessing.get_context("spawn")
            results = context.Queue()
            crashed = context.Process(target=_adopt_in_process, args=(orchestrator_path, kernel_path, manifest, True, results), kwargs={"source_revision": 1})
            crashed.start()
            crashed.join(20)
            self.assertFalse(crashed.is_alive())
            self.assertEqual(crashed.exitcode, 73)
            kernel = SQLiteKernel(kernel_path)
            sdk = Orchestrator(orchestrator_path, kernel)
            self.assertEqual(kernel.get_run_control("legacy")["state"], "paused")
            with sdk._transaction() as db:
                self.assertIsNone(db.execute("SELECT kernel_receipt FROM sdk_legacy_adoption_pages").fetchone()[0])
            kernel.close()
            resumed = context.Process(target=_adopt_in_process, args=(orchestrator_path, kernel_path, manifest, False, results), kwargs={"source_revision": 1})
            resumed.start()
            resumed.join(20)
            self.assertFalse(resumed.is_alive())
            self.assertEqual(resumed.exitcode, 0)
            self.assertEqual(results.get(timeout=2), ("paused", "closed"))
            kernel = SQLiteKernel(kernel_path)
            sdk = Orchestrator(orchestrator_path, kernel)
            control = kernel.get_run_control("legacy")
            self.assertEqual((control["state"], control["claims_used"], control["max_claims"], control["deadline_at"]),
                             ("paused", 3, max_claims, deadline))
            self.assertEqual(sdk.get_managed_control("legacy")["max_claims"], max_claims)
            self.assertEqual(kernel.get("legacy-execution").state, "queued")
            self.assertIsNone(kernel.claim("old-worker"))
            self.assertEqual(sdk.get_run("legacy")["application_state"], {"wait": "pending"})
            self.assertEqual(sdk.read_events("legacy")[:len(retained_events)], retained_events)
            kernel.close()
            process = context.Process(target=_revise_in_process, args=(orchestrator_path, kernel_path, manifest, "barrier", results), kwargs={"source_revision": 1})
            process.start()
            process.join(20)
            self.assertFalse(process.is_alive())
            self.assertEqual(process.exitcode, 74)
            kernel = SQLiteKernel(kernel_path)
            sdk = Orchestrator(orchestrator_path, kernel)
            self.assertEqual((kernel.get_run_control("legacy")["state"], kernel.get_run_control("legacy")["control_epoch"]), ("pausing", 1))
            with kernel._transaction() as (db, _):
                barrier_receipt = json.loads(db.execute("SELECT receipt_json FROM kernel_control_pause_receipts WHERE operation_id='adopt'").fetchone()[0])
            self.assertEqual((barrier_receipt["claims_used"], barrier_receipt["max_claims"], barrier_receipt["deadline_at"]), (3, max_claims, deadline))
            self.assertEqual(barrier_receipt["cleanup"], "unknown")
            with sdk._transaction() as db:
                self.assertIsNone(db.execute("SELECT kernel_receipt FROM sdk_control_operations WHERE operation_id='adopt'").fetchone()[0])
            kernel.close()
            manifest["isolation_expires_at"] += 60
            process = context.Process(target=_revise_in_process, args=(orchestrator_path, kernel_path, manifest, "commit", results), kwargs={"source_revision": 1})
            process.start()
            process.join(20)
            self.assertFalse(process.is_alive())
            self.assertEqual(process.exitcode, 0)
            self.assertEqual(results.get(timeout=2), (1, '{"revision":2,"wait":"pending"}'))
            kernel = SQLiteKernel(kernel_path)
            sdk = Orchestrator(orchestrator_path, kernel)
            with sdk._transaction() as db:
                self.assertEqual(json.loads(db.execute("SELECT kernel_receipt FROM sdk_control_operations WHERE operation_id='adopt'").fetchone()[0]), barrier_receipt)
            kernel.close()
            process = context.Process(target=_activate_in_process, args=(orchestrator_path, kernel_path, manifest, results), kwargs={"source_revision": 1})
            process.start()
            process.join(20)
            self.assertFalse(process.is_alive())
            self.assertEqual(process.exitcode, 0)
            self.assertEqual(results.get(timeout=2), ("paused", "active", 4, max_claims, deadline, {"revision": 2, "wait": "pending"}))
            with SQLiteKernel(kernel_path) as kernel:
                self.assertEqual(kernel.get("legacy-uncertain").to_dict(), old_execution)
                self.assertEqual(kernel.get_effect("legacy-effect"), old_effect)
            results.close()


if __name__ == "__main__":
    unittest.main()
