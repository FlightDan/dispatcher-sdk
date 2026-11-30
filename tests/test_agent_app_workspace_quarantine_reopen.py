"""An indeterminate AgentApp effect keeps its persistent workspace quarantined."""
import json
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from urllib.request import Request, urlopen

from dispatcher_sdk.agents.files import FileTools


# Preserve the subprocess and its complete fixture tree when cleanup or
# acceptance is uncertain. The mkdtemp-backed owner has no automatic finalizer.
_RETAINED = []


class _CleanupEvidence(RuntimeError):
    def __init__(self, owner_root, primary, errors, close_attempts):
        super().__init__(
            f"fixture cleanup is uncertain; retain owner directory {owner_root}; "
            f"primary={primary!r}; cleanup_errors={list(errors)!r}; "
            f"close_attempts={close_attempts!r}")
        self.owner_root = owner_root
        self.primary = primary
        self.errors = tuple(errors)
        self.close_attempts = close_attempts


def _tool(context, name, arguments):
    request = Request(context.tool_endpoint + "/call",
        data=json.dumps({"name": name, "arguments": arguments}).encode(),
        headers={"Authorization": "Bearer " + context.tool_token,
                 "Content-Type": "application/json"})
    with urlopen(request, timeout=15) as response:
        return json.load(response)


def _run_case(owner_root):
    from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult
    from dispatcher_sdk.agents.application import AgentExecutionError
    from dispatcher_sdk.agents.workspace_ownership import WorkspaceBusyError, WorkspaceOwnership
    from dispatcher_sdk.orchestrator.host import OrchestratorHostTimeoutError
    from unittest.mock import patch

    owner_root = Path(owner_root)
    state_dir = owner_root / "primary-state"
    foreign_state_dir = owner_root / "foreign-state"
    workspace_root = owner_root / "workspace"
    registry = owner_root / "workspace-registry"
    for path in (state_dir, foreign_state_dir, workspace_root, registry):
        path.mkdir(mode=0o700)

    entered = threading.Event()
    release = threading.Event()
    callback_returned = threading.Event()
    client_returned = threading.Event()
    reserve_entered = threading.Event()
    reserve_returned = threading.Event()
    adapter_inputs = []
    foreign_adapter_inputs = []
    observed = {}
    original_read = FileTools.read
    read_lock = threading.Lock()
    read_count = 0

    def gated_read(files, path):
        nonlocal read_count
        if path != "owned.txt":
            return original_read(files, path)
        with read_lock:
            read_count += 1
            call_number = read_count
        if call_number == 1:
            return original_read(files, path)
        observed["callback"] = threading.current_thread()
        entered.set()
        try:
            if not release.wait(60):
                raise TimeoutError("callback fixture gate expired")
            return original_read(files, path)
        finally:
            callback_returned.set()

    class OwnerAdapter:
        def execute(self, request, context):
            adapter_inputs.append(request.input)
            context.charge_turn()
            if request.input != "unknown-workspace-owner":
                raise AssertionError("unexpected owner adapter invocation")
            write = _tool(context, "file_write", {
                "path": "owned.txt", "content": "persistent workspace contents"})
            if write.get("isError"):
                raise RuntimeError("authenticated workspace write failed")
            first_read = _tool(context, "file_read", {"path": "owned.txt"})
            if first_read.get("isError"):
                raise RuntimeError("initial authenticated workspace read failed")

            def request_blocked_read():
                request = Request(context.tool_endpoint + "/call",
                    data=json.dumps({"name": "file_read",
                        "arguments": {"path": "owned.txt"}}).encode(),
                    headers={"Authorization": "Bearer " + context.tool_token,
                             "Content-Type": "application/json"})
                try:
                    with urlopen(request, timeout=45) as response:
                        response.read()
                    observed["client_outcome"] = {
                        "kind": "response",
                        "status": response.status,
                    }
                except BaseException as exc:
                    observed["client_outcome"] = {
                        "kind": "error",
                        "type": type(exc).__name__,
                        "message": str(exc),
                    }
                finally:
                    client_returned.set()

            client = threading.Thread(target=request_blocked_read,
                                      name="workspace-quarantine-client")
            observed["client"] = client
            context.register_worker(client)
            client.start()
            if not entered.wait(15):
                raise TimeoutError("authenticated workspace callback did not enter")
            return RuntimeResult("adapter-returned", "synthetic:" + request.invocation_id)

    class ForeignAdapter:
        def execute(self, request, context):
            foreign_adapter_inputs.append(request.input)
            context.charge_turn()
            return RuntimeResult("unexpected", "synthetic:" + request.invocation_id)

    spec = ApplicationSpec({"worker": {
        "files": {"read": ["owned.txt"], "write": ["owned.txt"]},
        "concurrency": {"agent": 1},
        "workspace": {"mode": "persistent", "path": str(workspace_root)},
    }}, defaults={
        "runtime": {"model": "synthetic/model"},
        "concurrency": {"application": 1},
        "budget": {"seconds": 120, "agent_calls": 5, "model_turns": 5},
    })

    app = reopened = foreign = None
    file_patch = patch.object(FileTools, "read", gated_read)
    file_patch.start()
    file_patch_active = True
    reserve_patch = None
    reserve_patch_active = False
    close_attempts = {}

    def close_host(label, instance, timeout, *, continue_after_timeout=False):
        attempts = close_attempts.setdefault(label, [])
        if attempts:
            previous = attempts[-1]
            if previous["instance_id"] != id(instance):
                raise RuntimeError(f"{label} close label was reused for a different instance")
            if previous["outcome"] == "completed":
                return
            if previous["outcome"] != "timed_out":
                previous_outcome = previous["outcome"]
                if previous_outcome == "in_progress":
                    previous["outcome"] = "unknown"
                    previous["error_type"] = "outcome_unconfirmed"
                prior_error = previous.get("error")
                raise RuntimeError(
                    f"refusing to retry {label} close with prior outcome {previous_outcome!r}") from prior_error
            if not continue_after_timeout:
                raise RuntimeError(f"{label} close continuation was not explicitly authorized")
        attempt = {"instance_id": id(instance), "timeout": timeout, "outcome": "in_progress"}
        attempts.append(attempt)
        try:
            instance.close(timeout=timeout)
        except BaseException as exc:
            known_timeout = (type(exc) is OrchestratorHostTimeoutError
                             and exc.report.status == "timed_out")
            attempt.update(outcome="timed_out" if known_timeout else "unknown",
                           error=exc, error_type=type(exc).__name__)
            raise
        else:
            attempt["outcome"] = "completed"

    def close_attempt_snapshot():
        return {
            label: [{"instance_id": attempt["instance_id"], "timeout": attempt["timeout"],
                     "outcome": attempt["outcome"],
                     **({"error_type": attempt["error_type"]} if "error_type" in attempt else {})}
                    for attempt in attempts]
            for label, attempts in close_attempts.items()
        }

    primary = None
    try:
        app = AgentApp(spec, state_dir=state_dir, adapter=OwnerAdapter(),
            workspace_roots=[workspace_root], workspace_registry=registry)
        invocation = app.worker("unknown-workspace-owner", request_id="unknown-workspace-owner")
        owner_request_id = invocation.request_id
        try:
            invocation.wait(30)
        except AgentExecutionError:
            pass
        else:
            raise AssertionError("callback cleanup failure did not preserve the unknown outcome")

        effect_id = "runtime:" + invocation.invocation_id
        effect = app.runtime.kernel.get_effect(effect_id)
        if effect.state != "indeterminate":
            raise AssertionError("the adapter effect was not left indeterminate")
        if not entered.is_set() or not observed.get("callback", threading.current_thread()).is_alive():
            raise AssertionError("the exact workspace callback was not live when the adapter returned")

        owners = app.workspace_ownership.pending_own()
        if len(owners) != 1:
            raise AssertionError(f"expected one workspace owner, got {owners!r}")
        owner_record = owners[0]
        owner_identity = owner_record["identity"]
        if owner_identity["invocation_id"] != invocation.invocation_id:
            raise AssertionError("workspace owner has the wrong invocation identity")
        if owner_identity["effect_id"] != effect_id or owner_record["roots"] != (str(workspace_root),):
            raise AssertionError("workspace owner does not match the exact effect and granted root")
        for key in ("execution_id", "lease_id", "attempt", "fence", "effect_id"):
            if owner_identity[key] != getattr(effect, key):
                raise AssertionError(f"workspace owner {key} differs from its runtime effect")
        if not app.workspace_ownership.locally_reserved(owner_identity, owner_record["roots"]):
            raise AssertionError("workspace owner is not locally held before shutdown")

        close_started = time.monotonic()
        try:
            close_host("primary", app, timeout=2)
        except OrchestratorHostTimeoutError as exc:
            elapsed = time.monotonic() - close_started
            if (type(exc) is not OrchestratorHostTimeoutError
                    or exc.report.status != "timed_out" or elapsed < 1.0):
                raise AssertionError(
                    "initial close did not fail at the bounded SDK host cleanup wait: "
                    f"elapsed={elapsed:.3f}s, error={exc!r}") from exc
        else:
            raise AssertionError("application closed while its exact callback was live")
        if not observed["callback"].is_alive():
            raise AssertionError("active callback ownership was lost during the first close")

        release.set()
        if not callback_returned.wait(10):
            raise AssertionError("exact registered workspace callback did not return after release")
        callback = observed["callback"]
        client = observed["client"]
        callback.join(5)
        client.join(5)
        if callback.is_alive() or client.is_alive():
            raise AssertionError("exact workspace callback or client thread remained live")
        if not client_returned.is_set() or "client_outcome" not in observed:
            raise AssertionError("exact authenticated workspace client terminated without a retained outcome")
        close_host("primary", app, timeout=10, continue_after_timeout=True)
        if app.workspace_ownership.pending_own() != [owner_record]:
            raise AssertionError("closing the quiescent host retired an unknown workspace owner")

        file_patch.stop()
        file_patch_active = False
        reopened = AgentApp(spec, state_dir=state_dir, adapter=OwnerAdapter(),
            workspace_roots=[workspace_root], workspace_registry=registry)
        recovered_effect = reopened.runtime.kernel.get_effect(effect_id)
        if recovered_effect.state != "indeterminate":
            raise AssertionError("reopening resolved or lost the indeterminate runtime effect")
        if reopened.workspace_ownership.pending_own() != [owner_record]:
            raise AssertionError("reopen did not retain the exact same-workspace quarantine")
        if adapter_inputs != ["unknown-workspace-owner"]:
            raise AssertionError("the indeterminate invocation was replayed")

        foreign = AgentApp(spec, state_dir=foreign_state_dir, adapter=ForeignAdapter(),
            workspace_roots=[workspace_root], workspace_registry=registry)
        original_reserve = WorkspaceOwnership.reserve

        def observe_foreign_reserve(ledger, identity, paths, *, active):
            if ledger is foreign.workspace_ownership:
                observed["foreign_identity"] = dict(identity)
                observed["foreign_paths"] = dict(paths)
                reserve_entered.set()
                try:
                    return original_reserve(ledger, identity, paths, active=active)
                except WorkspaceBusyError as exc:
                    observed["foreign_error"] = exc
                    raise
                finally:
                    reserve_returned.set()
            return original_reserve(ledger, identity, paths, active=active)

        reserve_patch = patch.object(WorkspaceOwnership, "reserve", new=observe_foreign_reserve)
        reserve_patch.start()
        reserve_patch_active = True
        foreign_invocation = foreign.worker("foreign-workspace-probe", request_id="foreign-workspace-probe")
        if not reserve_entered.wait(15):
            raise AssertionError("foreign app did not reach its real workspace reserve call")
        if not reserve_returned.wait(5):
            raise AssertionError("foreign workspace reserve did not settle against the retained owner")
        foreign_error = observed.get("foreign_error")
        if type(foreign_error) is not WorkspaceBusyError or str(foreign_error) != "workspace has an unresolved owner":
            raise AssertionError(f"foreign reserve failed for an unexpected reason: {foreign_error!r}")
        if observed["foreign_identity"]["invocation_id"] != foreign_invocation.invocation_id:
            raise AssertionError("observed workspace reserve belongs to another invocation")
        if observed["foreign_identity"]["invocation_id"] == owner_identity["invocation_id"]:
            raise AssertionError("foreign reserve reused the original invocation identity")
        if observed["foreign_paths"]["roots"] != (str(workspace_root),):
            raise AssertionError("foreign reserve did not request the quarantined workspace root")
        try:
            foreign_invocation.wait(15)
        except AgentExecutionError:
            pass
        else:
            raise AssertionError("foreign invocation succeeded despite the unresolved workspace owner")
        foreign_snapshot = dict(foreign_invocation.snapshot)
        if foreign_snapshot["state"] != "failed":
            raise AssertionError(f"foreign invocation did not fail cleanly: {foreign_snapshot!r}")
        if foreign_adapter_inputs:
            raise AssertionError(f"foreign adapter ran before workspace admission: {foreign_adapter_inputs!r}")
        if foreign.workspace_ownership.pending_own():
            raise AssertionError("failed foreign admission left a partial workspace owner")
        if reopened.workspace_ownership.pending_own() != [owner_record]:
            raise AssertionError("foreign rejection changed the original workspace quarantine")
        try:
            foreign.runtime.kernel.get_effect("runtime:" + foreign_invocation.invocation_id)
        except KeyError:
            pass
        else:
            raise AssertionError("foreign runtime effect began before workspace ownership was granted")

        reserve_patch.stop()
        reserve_patch_active = False
        close_host("foreign", foreign, timeout=10)
        close_host("reopened", reopened, timeout=10)
        evidence = {
            "status": "ok",
            "original_effect_state_after_reopen": recovered_effect.state,
            "adapter_inputs": adapter_inputs,
            "blocked_http_client_outcome": observed["client_outcome"],
            "close_attempts": close_attempt_snapshot(),
            "workspace_owner_invocation_id": owner_identity["invocation_id"],
            "workspace_owner_request_id": owner_request_id,
            "workspace_owner_roots": list(owner_record["roots"]),
            "workspace_owner_identity": {
                key: owner_identity[key]
                for key in ("execution_id", "lease_id", "attempt", "fence", "effect_id", "deadline")},
            "foreign_workspace_error": str(foreign_error),
            "foreign_invocation_id": foreign_invocation.invocation_id,
            "foreign_invocation_state": foreign_snapshot["state"],
            "foreign_adapter_inputs": foreign_adapter_inputs,
        }
    except BaseException as exc:
        primary = exc
        raise
    finally:
        release.set()
        cleanup_errors = []
        if reserve_patch_active:
            try:
                reserve_patch.stop()
            except BaseException as exc:
                cleanup_errors.append(exc)
        if file_patch_active:
            try:
                file_patch.stop()
            except BaseException as exc:
                cleanup_errors.append(exc)
        callback = observed.get("callback")
        client = observed.get("client")
        for thread in (callback, client):
            if thread is not None and thread.ident is not None:
                try:
                    thread.join(10)
                    if thread.is_alive():
                        raise TimeoutError(f"fixture thread {thread.name!r} remains active")
                except BaseException as exc:
                    cleanup_errors.append(exc)
        for instance in (foreign, reopened, app):
            if instance is not None:
                label = ("foreign" if instance is foreign else
                         "reopened" if instance is reopened else "primary")
                attempts = close_attempts.get(label, [])
                if attempts and attempts[-1]["outcome"] == "in_progress":
                    attempts[-1]["outcome"] = "unknown"
                    attempts[-1]["error_type"] = "outcome_unconfirmed"
                if attempts and attempts[-1]["outcome"] == "completed":
                    continue
                if attempts and attempts[-1]["outcome"] == "unknown":
                    cleanup_errors.append(RuntimeError(
                        f"{label} close outcome is unknown; refusing to retry"))
                    continue
                try:
                    close_host(label, instance, timeout=15,
                               continue_after_timeout=bool(attempts))
                except BaseException as exc:
                    cleanup_errors.append(exc)
        close_snapshot = close_attempt_snapshot()
        for label, attempts in close_snapshot.items():
            if attempts and attempts[-1]["outcome"] in {"timed_out", "unknown"}:
                cleanup_errors.append(RuntimeError(
                    f"{label} close remains unresolved: {attempts[-1]!r}"))
        interruption = next((error for error in cleanup_errors
                             if not isinstance(error, Exception)), None)
        if interruption is not None and (primary is None or isinstance(primary, Exception)):
            raise interruption from _CleanupEvidence(owner_root, primary, cleanup_errors,
                                                       close_snapshot)
        if primary is None and cleanup_errors:
            raise RuntimeError(str(_CleanupEvidence(
                owner_root, None, cleanup_errors, close_snapshot))) from cleanup_errors[0]
        if primary is not None and cleanup_errors:
            # Preserve the primary exception and attach the cleanup evidence;
            # a later interruption, if any, already took priority above.
            primary.__cause__ = _CleanupEvidence(owner_root, primary, cleanup_errors,
                                                  close_snapshot)

    # Emit success only after all owned threads and hosts have been confirmed
    # quiescent. Any uncertain cleanup leaves the fixture directory for review.
    sys.stdout.write(json.dumps(evidence, sort_keys=True) + "\n")
    sys.stdout.flush()


class WorkspaceQuarantineReopenTests(unittest.TestCase):
    @unittest.skipUnless(FileTools._supported(), "Linux openat2 required")
    def test_indeterminate_effect_keeps_same_workspace_quarantined_after_reopen(self):
        try:
            with socket.socket() as probe:
                probe.bind(("127.0.0.1", 0))
        except OSError as exc:
            self.skipTest("loopback unavailable: " + str(exc))

        owner_root = Path(tempfile.mkdtemp(prefix="agent-workspace-quarantine-"))
        runner = (
            "import sys; sys.path.insert(0, sys.argv[2]); "
            "from test_agent_app_workspace_quarantine_reopen import _run_case; "
            "_run_case(sys.argv[1])"
        )
        try:
            process = subprocess.Popen([
                sys.executable, "-c", runner, str(owner_root),
                str(Path(__file__).resolve().parent),
            ], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        except BaseException as exc:
            _RETAINED.append((None, owner_root))
            raise AssertionError(f"child could not start; fixture directory retained at {owner_root}") from exc
        try:
            stdout, stderr = process.communicate(timeout=90)
        except subprocess.TimeoutExpired:
            _RETAINED.append((process, owner_root))
            self.fail(f"workspace quarantine child remained active; fixture directory retained at {owner_root}")
        except BaseException as exc:
            _RETAINED.append((process, owner_root))
            raise AssertionError(f"child result collection failed; fixture directory retained at {owner_root}") from exc
        try:
            output = stdout.strip().splitlines()
            self.assertTrue(output, f"child emitted no evidence; stderr={stderr!r}")
            try:
                report = json.loads(output[-1])
            except json.JSONDecodeError as exc:
                self.fail(f"child emitted invalid evidence {stdout!r}; stderr={stderr!r}: {exc}")
            self.assertEqual(process.returncode, 0, f"child report={report!r}; stderr={stderr!r}")
            self.assertEqual(report["status"], "ok", report)
            self.assertEqual(report["original_effect_state_after_reopen"], "indeterminate")
            self.assertEqual(report["adapter_inputs"], ["unknown-workspace-owner"])
            close_attempts = report["close_attempts"]
            self.assertEqual([attempt["outcome"] for attempt in close_attempts["primary"]],
                             ["timed_out", "completed"])
            self.assertEqual([attempt["outcome"] for attempt in close_attempts["foreign"]],
                             ["completed"])
            self.assertEqual([attempt["outcome"] for attempt in close_attempts["reopened"]],
                             ["completed"])
            client_outcome = report["blocked_http_client_outcome"]
            self.assertIn(client_outcome.get("kind"), {"response", "error"})
            if client_outcome["kind"] == "response":
                self.assertIsInstance(client_outcome.get("status"), int)
            else:
                self.assertTrue(client_outcome.get("type"))
            self.assertTrue(report["workspace_owner_invocation_id"])
            self.assertEqual(report["workspace_owner_request_id"], "unknown-workspace-owner")
            self.assertEqual(report["workspace_owner_roots"], [str(owner_root / "workspace")])
            self.assertEqual(report["foreign_workspace_error"], "workspace has an unresolved owner")
            self.assertTrue(report["foreign_invocation_id"])
            self.assertNotEqual(report["foreign_invocation_id"], report["workspace_owner_invocation_id"])
            self.assertEqual(report["foreign_invocation_state"], "failed")
            self.assertEqual(report["foreign_adapter_inputs"], [])
            self.assertEqual(set(report["workspace_owner_identity"]), {
                "execution_id", "lease_id", "attempt", "fence", "effect_id", "deadline"})
        except BaseException as exc:
            _RETAINED.append((process, owner_root))
            if isinstance(exc, Exception):
                raise AssertionError(
                    f"child report validation failed: {exc!r}; fixture directory retained at {owner_root}") from exc
            raise
        try:
            shutil.rmtree(owner_root)
        except BaseException as exc:
            _RETAINED.append((process, owner_root))
            raise AssertionError(f"could not clean successful fixture directory {owner_root}") from exc


if __name__ == "__main__":
    unittest.main()
