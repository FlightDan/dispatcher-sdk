"""Original enclosing subreaper cleanup can release a nested native reservation."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, nullcontext
import json
import os
from pathlib import Path
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace
import unittest

from dispatcher_sdk.agents import AgentApp, ApplicationSpec
from dispatcher_sdk.agents.defaults import agent_defaults
from dispatcher_sdk.agents.native_ownership import NativeCleanupUnknownError, NativeOwnershipLedger
from dispatcher_sdk.agents.opencode import OpenCodeAdapter
from dispatcher_sdk.agents.store import AgentStore
from dispatcher_sdk.execution_kernel import Runtime


class _FixtureOpenCodeAdapter:
    def __init__(self, root):
        self.root = root

    def execute(self, request, context):
        proxy = SimpleNamespace(base_url="http://127.0.0.1:1", token="fixture")
        return OpenCodeAdapter()._execute_metered(request, context, str(self.root / "opencode"),
            "fixture", "model", proxy, "@ai-sdk/openai-compatible")


def _agent(root):
    spec = ApplicationSpec({"worker": {
        "files": {"read": ["owned.txt"], "write": ["owned.txt"]},
        "workspace": {"mode": "persistent", "path": str(root / "workspace")},
    }}, defaults={"runtime": {"model": "fixture/model"}, "concurrency": {"application": 1},
                  "budget": {"seconds": 60, "agent_calls": 1, "model_turns": 1}})
    return AgentApp(spec, state_dir=root / "agent", adapter=_FixtureOpenCodeAdapter(root),
                    workspace_roots=[root / "workspace"], workspace_registry=root / "registry")


def _outer(payload, context):
    root = Path(payload["root"])
    with closing(_agent(root)) as app:
        invocation = app.worker("fixture", request_id="nested")
        (root / "invocation").write_text(invocation.invocation_id, encoding="ascii")
        return invocation.wait(45)


_outer.__execution_kernel_revision__ = "nested-native-cleanup-fixture-v1"


def _wait_for_file(path, timeout=10):
    until = time.monotonic() + timeout
    while time.monotonic() < until:
        try:
            value = path.read_text(encoding="ascii")
        except FileNotFoundError:
            value = ""
        if value:
            return value
        time.sleep(.01)
    raise TimeoutError(f"{path.name} was never published")


def _write_fixture_server(root):
    script = root / "opencode"
    script.write_text("#!" + sys.executable + "\n" + f"""
import json
from http.server import BaseHTTPRequestHandler, HTTPServer
import os
from pathlib import Path
import time

class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def reply(self, data):
        body = json.dumps(data).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        self.reply({{"healthy": True, "version": "fixture"}})

    def do_POST(self):
        self.rfile.read(int(self.headers["Content-Length"]))
        if self.path == "/session":
            self.reply({{"id": "fixture-session"}})
            return
        guard = os.getppid()
        if os.fork() == 0:
            os.setsid()
            Path({str(root / "native-pids")!r}).write_text(
                str(guard) + " " + str(os.getpid()), encoding="ascii")
            time.sleep(60)
            os._exit(1)
        time.sleep(60)

server = HTTPServer(("127.0.0.1", 0), Handler)
print("opencode server listening on http://127.0.0.1:" + str(server.server_address[1]), flush=True)
server.serve_forever()
""", encoding="utf-8")
    script.chmod(0o700)


@unittest.skipUnless(sys.platform.startswith("linux"), "Linux native guard required")
class NativeEnclosingCleanupTests(unittest.TestCase):
    def test_guard_reaps_clone_children_with_non_sigchld_exit_signal(self):
        result = subprocess.run([sys.executable, "-c", """
import ctypes
import os
import signal
import time

from dispatcher_sdk.agents.native_guard import _cleanup

stack = ctypes.create_string_buffer(1024 * 1024)
entry = ctypes.CFUNCTYPE(ctypes.c_int, ctypes.c_void_p)

@entry
def child(_):
    time.sleep(30)
    return 0

clone = ctypes.CDLL(None, use_errno=True).clone
clone.argtypes = [entry, ctypes.c_void_p, ctypes.c_int, ctypes.c_void_p]
clone.restype = ctypes.c_int
signal.signal(signal.SIGUSR1, signal.SIG_IGN)
pid = clone(child, ctypes.addressof(stack) + len(stack), signal.SIGUSR1, None)
if pid < 1:
    raise OSError(ctypes.get_errno(), "fixture clone failed")

try:
    if not _cleanup(time.monotonic() + 2):
        raise AssertionError("native cleanup remained unresolved")
    try:
        os.waitpid(pid, os.WNOHANG | 0x40000000)
    except ChildProcessError:
        pid = None
    else:
        raise AssertionError("native cleanup did not reap the clone child")
finally:
    if pid is not None:
        try:
            os.kill(pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        os.waitpid(pid, 0x40000000)
"""], capture_output=True, text=True, timeout=5)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_cancelled_outer_worker_releases_only_proven_inner_cleanup(self):
        self._exercise_cancelled_outer_worker(journal_contended=False)

    def test_cancelled_outer_worker_reconciles_parent_containment_handoff(self):
        self._exercise_cancelled_outer_worker(journal_contended=True)

    def _exercise_cancelled_outer_worker(self, *, journal_contended):
        try:
            with socket.socket() as probe:
                probe.bind(("127.0.0.1", 0))
        except OSError as exc:
            self.skipTest(f"loopback unavailable: {exc}")

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "workspace").mkdir(mode=0o700)
            (root / "registry").mkdir(mode=0o700)
            _write_fixture_server(root)

            with Runtime(root / "outer.db", {"nested": _outer}, isolation_mode="process") as runtime:
                settlement_path = runtime._settlement_journal.path
                runtime.submit(runtime.command("nested", execution_id="outer", idempotency_key="outer",
                    correlation_id="run", timeout_seconds=35, payload={"root": str(root)}))
                with ThreadPoolExecutor(max_workers=1) as workers:
                    result = workers.submit(runtime.run_once)
                    invocation = _wait_for_file(root / "invocation")
                    guard, detached = map(int, _wait_for_file(root / "native-pids").split())
                    os.kill(detached, 0)

                    state_dir = root / "agent"
                    receipt_dir = state_dir / "native-receipts"
                    ledger = NativeOwnershipLedger(AgentStore(state_dir / "control.sqlite3"), receipt_dir)
                    operation, = ledger.for_invocation(invocation)
                    operation_id = operation["operation_id"]
                    self.assertEqual(operation["state"], "authorized")
                    with self.assertRaises(NativeCleanupUnknownError):
                        ledger.complete(operation_id)

                    # Hold the inner receipt producer so only the outer
                    # subreaper can retain positive cleanup evidence.
                    os.kill(guard, signal.SIGSTOP)
                    current = runtime.kernel.get("outer")
                    lock = closing(sqlite3.connect(settlement_path)) if journal_contended else nullcontext()
                    with lock as blocked_writer:
                        if blocked_writer is not None:
                            blocked_writer.execute("BEGIN IMMEDIATE")
                        runtime.cancel("outer", expected_revision=current.revision, timeout_seconds=3)
                        self.assertEqual(result.result(timeout=5).state, "cancelled")
                        with self.assertRaises(ProcessLookupError):
                            os.kill(detached, 0)
                        if blocked_writer is not None:
                            with self.assertRaises(NativeCleanupUnknownError):
                                ledger.complete(operation_id)
                            blocked_writer.rollback()

                receipt_path = receipt_dir / (operation_id + ".json")
                self.assertFalse(receipt_path.exists())
                receipt_path.write_text("{}", encoding="utf-8")
                receipt_path.chmod(0o600)
                with self.assertRaises(NativeCleanupUnknownError):
                    ledger.complete(operation_id)
                receipt_path.unlink()

                with ledger.store.transaction() as db:
                    enclosure, tag = db.execute("SELECT enclosure,tag FROM agent_native_enclosures WHERE operation_id=?",
                                                (operation_id,)).fetchone()

            phase = "posix_worker_containment_handoff" if journal_contended else "posix_supervisor_identity"
            with closing(sqlite3.connect(settlement_path)) as journal:
                proof = journal.execute(
                    "SELECT evidence_json FROM settlement_notes WHERE execution_id=? AND attempt=? AND fence=? AND phase=?",
                    ("outer", current.attempt, current.fence, phase)).fetchone()
                self.assertIsNotNone(proof, phase)
                self.assertEqual(json.loads(proof[0])["launch_id"], json.loads(enclosure)["launch_id"])
                if journal_contended:
                    self.assertIsNone(journal.execute(
                        "SELECT 1 FROM settlement_notes WHERE execution_id=? AND attempt=? AND fence=? AND phase=?",
                        ("outer", current.attempt, current.fence, "posix_supervisor_identity")).fetchone())

            with ledger.store.transaction() as db:
                tampered = ("1" if tag.startswith("0") else "0") + tag[1:]
                db.execute("UPDATE agent_native_enclosures SET tag=? WHERE operation_id=?",
                           (tampered, operation_id))
            with self.assertRaises(NativeCleanupUnknownError):
                ledger.complete(operation_id)
            with ledger.store.transaction() as db:
                db.execute("UPDATE agent_native_enclosures SET tag=? WHERE operation_id=?",
                           (tag, operation_id))

            other_store = AgentStore(root / "ordinary.db")
            other_ledger = NativeOwnershipLedger(other_store, root / "ordinary-receipts")
            row = other_store.accept("ordinary", "worker", "v1", agent_defaults(), "x", "x")
            other_identity = {
                **{key: operation[key] for key in ("execution_id", "lease_id", "attempt", "fence", "deadline")},
                "invocation_id": row["invocation_id"], "effect_id": "runtime:" + row["invocation_id"],
            }
            other_id = other_ledger.prepare(other_identity)["operation_id"]
            other_ledger.authorize(other_id, other_identity)
            with self.assertRaises(NativeCleanupUnknownError):
                other_ledger.complete(other_id)
            with other_store.transaction() as db:
                db.execute("INSERT INTO agent_native_enclosures VALUES(?,?,?)", (other_id, enclosure, tag))
            with self.assertRaises(NativeCleanupUnknownError):
                other_ledger.complete(other_id)
            self.assertEqual(other_ledger.get(other_id)["state"], "authorized")

            with closing(_agent(root)) as reopened:
                receipts = reopened.native_ownership.for_invocation(invocation)
                self.assertEqual(len(receipts), 1)
                native = receipts[0]
                self.assertEqual(native["state"], "cleaned")
                self.assertEqual(native["receipt"], {
                    **{key: value for key, value in operation.items() if key not in ("state", "receipt")},
                    "tree_cleanup": "confirmed", "cleanup_source": "enclosing_posix_supervisor_containment",
                })
                self.assertEqual(reopened.workspace_ownership.pending_own(), [])
                with reopened.store.transaction(_read_only=True) as db:
                    reservation = db.execute("SELECT state,proof FROM agent_resource_ownership WHERE invocation_id=?",
                                             (invocation,)).fetchone()
                self.assertEqual(reservation["state"], "released")
                self.assertEqual(json.loads(reservation["proof"]),
                                 {"kind": "native_cleanup", "receipts": [native["receipt"]]})
                row = reopened.store.get(invocation)
                self.assertIsNone(row["result"])
                effect = reopened.runtime.kernel.get_effect(operation["effect_id"])
                self.assertIn(effect.state, ("performing", "indeterminate"))
                self.assertEqual(effect.execution_id, operation["execution_id"])


if __name__ == "__main__":
    unittest.main()
