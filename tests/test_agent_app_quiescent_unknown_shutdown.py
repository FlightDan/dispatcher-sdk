"""Quiescent callback shutdown keeps an indeterminate invocation quarantined."""
import json
import os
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


# Keep the process and its state directory reachable if a child cannot prove
# that its exact callback and application owners have settled.
_RETAINED = []


def _emit_and_exit(report, code):
    sys.stdout.write(json.dumps(report, sort_keys=True) + "\n")
    sys.stdout.flush()
    os._exit(code)


def _run_case(state_dir):
    from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult
    from dispatcher_sdk.agents.admission import AdmissionPool
    from dispatcher_sdk.agents.application import AgentExecutionError
    from dispatcher_sdk.agents.files import FileTools
    from dispatcher_sdk.orchestrator.host import OrchestratorHostTimeoutError
    from unittest.mock import patch

    entered = threading.Event()
    release = threading.Event()
    returned = threading.Event()
    probe_entered = threading.Event()
    probe_acquire_entered = threading.Event()
    probe_acquire_returned = threading.Event()
    adapter_inputs = []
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
            returned.set()

    class Adapter:
        def execute(self, request, context):
            adapter_inputs.append(request.input)
            context.charge_turn()
            if request.input == "probe-after-unknown":
                probe_entered.set()
                return RuntimeResult("probe", "synthetic:" + request.invocation_id)

            (request.workspace / "owned.txt").write_text("real callback contents", encoding="utf-8")
            observed["context"] = context
            with context._workers_lock:
                observed["server"] = next(iter(context._owned_servers))

            def request_file_read():
                return Request(context.tool_endpoint + "/call",
                    data=json.dumps({"name": "file_read", "arguments": {"path": "owned.txt"}}).encode(),
                    headers={"Authorization": "Bearer " + context.tool_token,
                             "Content-Type": "application/json"})

            with urlopen(request_file_read(), timeout=15) as response:
                if response.status != 200:
                    raise RuntimeError("initial authenticated callback failed")
                response.read()

            def call_blocked_callback():
                try:
                    with urlopen(request_file_read(), timeout=45) as response:
                        response.read()
                except Exception as exc:
                    observed["client_error"] = type(exc).__name__

            client = threading.Thread(target=call_blocked_callback, name="quiescent-unknown-client")
            observed["client"] = client
            context.register_worker(client)
            client.start()
            if not entered.wait(15):
                raise TimeoutError("authenticated tool callback did not enter")
            return RuntimeResult("adapter-returned", "synthetic:" + request.invocation_id)

    spec = ApplicationSpec({"worker": {
        "files": {"read": ["owned.txt"]},
        "concurrency": {"agent": 1},
    }}, defaults={
        "runtime": {"model": "synthetic/model"},
        "concurrency": {"application": 1},
        "budget": {"seconds": 120, "agent_calls": 5, "model_turns": 5},
    })
    adapter = Adapter()
    app = None
    reopened = None
    acquire_patcher = None
    patcher = patch.object(FileTools, "read", gated_read)
    patcher.start()
    patch_active = True
    acquire_patch_active = False
    try:
        app = AgentApp(spec, state_dir=state_dir, adapter=adapter)
        invocation = app.worker("unknown-result", request_id="unknown-result")
        try:
            invocation.wait(25)
        except AgentExecutionError:
            pass
        else:
            raise AssertionError("callback cleanup failure did not preserve the unknown outcome")
        effect_id = "runtime:" + invocation.invocation_id
        effect_state = app.runtime.kernel.get_effect(effect_id).state
        if effect_state != "indeterminate":
            raise AssertionError("the adapter effect was not left indeterminate")
        if not entered.is_set() or not observed.get("callback", threading.current_thread()).is_alive():
            raise AssertionError("the exact callback was not live when the adapter returned")

        # The Kernel and reservation must remain owned while a real callback is
        # still executing. This bounded close is expected to time out.
        close_started = time.monotonic()
        try:
            app.close(timeout=2)
        except OrchestratorHostTimeoutError as exc:
            elapsed = time.monotonic() - close_started
            if (type(exc) is not OrchestratorHostTimeoutError
                    or exc.report.status != "timed_out"
                    or elapsed < 1.0):
                raise AssertionError(
                    "initial close did not fail at the bounded SDK host cleanup wait: "
                    f"elapsed={elapsed:.3f}s, error={exc!r}"
                ) from exc
        else:
            raise AssertionError("application closed while its exact callback was live")
        if app._closed or not observed["callback"].is_alive():
            raise AssertionError("active callback ownership was lost during the first close")

        release.set()
        if not returned.wait(10):
            raise AssertionError("exact registered callback did not return after release")
        callback = observed["callback"]
        client = observed["client"]
        callback.join(5)
        client.join(5)
        if callback.is_alive() or client.is_alive():
            raise AssertionError("exact callback or client thread remained live")
        context = observed["context"]
        server = observed["server"]
        cleanup_deadline = time.monotonic() + 5
        while not server.cleanup_complete and time.monotonic() < cleanup_deadline:
            time.sleep(.02)
        if not server.cleanup_complete or not context.cleanup_complete():
            raise AssertionError("registered resource/callback cleanup was not confirmed")
        # The adapter uses only the local file callback; it creates no native
        # operations whose cleanup receipt could legitimately resolve the effect.
        try:
            app.close(timeout=5)
        except BaseException as exc:
            _emit_and_exit({
                "status": "close_failed_after_quiescence",
                "error_type": type(exc).__name__,
                "callback_quiesced": not callback.is_alive(),
                "resource_cleanup_complete": server.cleanup_complete,
                "effect_state": effect_state,
            }, 23)
        if not app._closed:
            _emit_and_exit({"status": "close_returned_without_releasing_app"}, 24)

        # Reopening must retain both the public recovery state and the capacity
        # quarantine. A real SDK-dispatched probe reaches a running attempt but
        # cannot enter the adapter while the unresolved reservation occupies the
        # sole application/role slot.
        patcher.stop()
        patch_active = False
        reopened = AgentApp(spec, state_dir=state_dir, adapter=adapter)
        recovered_effect_state = reopened.runtime.kernel.get_effect(effect_id).state
        if recovered_effect_state != "indeterminate":
            raise AssertionError("reopening resolved or lost the indeterminate business effect")
        if adapter_inputs != ["unknown-result"]:
            raise AssertionError("the indeterminate invocation was replayed")

        original_acquire = AdmissionPool.acquire

        def observe_probe_acquire(pool, invocation_id, *args, **kwargs):
            if pool is reopened.admission:
                observed["probe_admission_identity"] = invocation_id
                probe_acquire_entered.set()
                try:
                    return original_acquire(pool, invocation_id, *args, **kwargs)
                finally:
                    probe_acquire_returned.set()
            return original_acquire(pool, invocation_id, *args, **kwargs)

        acquire_patcher = patch.object(AdmissionPool, "acquire", new=observe_probe_acquire)
        acquire_patcher.start()
        acquire_patch_active = True
        probe = reopened.worker("probe-after-unknown", request_id="probe-after-unknown")
        deadline = time.monotonic() + 10
        running = False
        while time.monotonic() < deadline:
            if probe_entered.is_set():
                raise AssertionError("reopened host reused capacity held by the unresolved reservation")
            task = probe.run.snapshot["tasks"].get(probe.invocation_id)
            attempts = [] if task is None else task.get("attempts", [])
            if (probe_acquire_entered.is_set() and attempts
                    and attempts[-1].get("state") == "running"):
                running = True
                break
            time.sleep(.02)
        if not running or observed.get("probe_admission_identity") != probe.invocation_id:
            raise AssertionError("probe did not reach its exact SDK admission wait")
        if probe_acquire_returned.wait(1) or probe_entered.is_set():
            raise AssertionError("probe admission did not remain blocked by the restored reservation")
        if adapter_inputs != ["unknown-result"]:
            raise AssertionError("probe unexpectedly entered the adapter")

        probe.cancel()
        try:
            probe.wait(8)
        except AgentExecutionError:
            pass
        if not probe_acquire_returned.is_set():
            raise AssertionError("cancelling the blocked probe did not settle its exact admission wait")
        acquire_patcher.stop()
        acquire_patch_active = False
        probe_state = probe.state
        if probe_state not in {"cancelled", "failed", "recovery_required"}:
            raise AssertionError("the capacity probe did not settle after cancellation")
        reopened.close(timeout=10)
        sys.stdout.write(json.dumps({
            "status": "ok",
            "callback_quiesced": True,
            "resource_cleanup_complete": True,
            "original_effect_state_after_reopen": recovered_effect_state,
            "adapter_inputs": adapter_inputs,
            "probe_state": probe_state,
        }, sort_keys=True) + "\n")
        sys.stdout.flush()
    finally:
        release.set()
        if acquire_patch_active:
            acquire_patcher.stop()
        if patch_active:
            patcher.stop()
        if reopened is not None and not reopened._closed:
            try:
                reopened.close(timeout=10)
            except BaseException:
                # Leave the exact subprocess owner alive for the parent to
                # retain if ordinary bounded cleanup cannot settle it.
                pass
        if app is not None and not app._closed:
            callback = observed.get("callback")
            client = observed.get("client")
            if callback is not None:
                callback.join(10)
            if client is not None:
                client.join(10)
            context = observed.get("context")
            server = observed.get("server")
            cleanup_deadline = time.monotonic() + 5
            while (((server is not None and not server.cleanup_complete)
                    or (context is not None and not context.cleanup_complete()))
                    and time.monotonic() < cleanup_deadline):
                time.sleep(.02)
            settled = ((callback is None or not callback.is_alive())
                and (client is None or not client.is_alive())
                and (context is None or context.cleanup_complete())
                and (server is None or server.cleanup_complete))
            if settled:
                try:
                    app.close(timeout=10)
                except BaseException:
                    # At this point the exact callback and registered resource
                    # have settled; process exit is the final owner boundary.
                    _emit_and_exit({"status": "application_fixture_cleanup_unconfirmed"}, 26)


class AgentAppQuiescentUnknownShutdownTests(unittest.TestCase):
    @unittest.skipUnless(FileTools._supported(), "Linux openat2 required")
    def test_quiescent_close_preserves_unknown_outcome_and_capacity_across_reopen(self):
        try:
            with socket.socket() as probe:
                probe.bind(("127.0.0.1", 0))
        except OSError as exc:
            self.skipTest("loopback unavailable: " + str(exc))

        state_dir = Path(tempfile.mkdtemp(prefix="agent-quiescent-unknown-"))
        runner = (
            "import sys; sys.path.insert(0, sys.argv[2]); "
            "from test_agent_app_quiescent_unknown_shutdown import _run_case; "
            "_run_case(sys.argv[1])"
        )
        try:
            process = subprocess.Popen([
                sys.executable, "-c", runner, str(state_dir), str(Path(__file__).resolve().parent),
            ], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        except BaseException as exc:
            _RETAINED.append((None, state_dir))
            raise AssertionError(f"could not start child; state directory retained at {state_dir}") from exc
        try:
            stdout, stderr = process.communicate(timeout=80)
        except subprocess.TimeoutExpired:
            _RETAINED.append((process, state_dir))
            self.fail(f"quiescent shutdown child remained active; state directory retained at {state_dir}")
        except BaseException as exc:
            _RETAINED.append((process, state_dir))
            raise AssertionError(f"could not collect child result; state directory retained at {state_dir}") from exc
        try:
            output = stdout.strip().splitlines()
            self.assertTrue(output, f"child emitted no evidence; stderr={stderr!r}")
            try:
                report = json.loads(output[-1])
            except json.JSONDecodeError as exc:
                self.fail(f"child emitted invalid evidence {stdout!r}; stderr={stderr!r}: {exc}")
            self.assertEqual(process.returncode, 0, f"child report={report!r}; stderr={stderr!r}")
            self.assertEqual(report["status"], "ok", report)
            self.assertTrue(report["callback_quiesced"])
            self.assertTrue(report["resource_cleanup_complete"])
            self.assertEqual(report["original_effect_state_after_reopen"], "indeterminate")
            self.assertEqual(report["adapter_inputs"], ["unknown-result"])
            self.assertIn(report["probe_state"], {"cancelled", "failed", "recovery_required"})
        except BaseException as exc:
            # Preserve the exact on-disk recovery evidence whenever the child
            # did not produce a fully validated success report.
            _RETAINED.append((process, state_dir))
            if isinstance(exc, AssertionError):
                raise AssertionError(f"{exc}; state directory retained at {state_dir}") from exc
            raise
        try:
            shutil.rmtree(state_dir)
        except BaseException as exc:
            # Cleanup failure leaves the state owner useful for diagnosis too.
            _RETAINED.append((process, state_dir))
            raise AssertionError(f"could not clean successful state directory {state_dir}") from exc


if __name__ == "__main__":
    unittest.main()
