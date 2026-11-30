"""Durable resource claims; no model or execution-kernel table mutation."""
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace
import unittest

from dispatcher_sdk.agents.admission import AdmissionCancelled, AdmissionPool
from dispatcher_sdk.agents.defaults import agent_defaults
from dispatcher_sdk.agents.native_guard import _read_message, _send
from dispatcher_sdk.agents.native_ownership import NativeOwnershipLedger
from dispatcher_sdk.agents.resource_ownership import ResourceCleanupUnknownError, ResourceOwnershipLedger
from dispatcher_sdk.agents.store import AgentConflictError, AgentStore


CAPACITY = {"active": 2, "roles": {"worker": 2}, "memory": 10}


def identity(invocation="one"):
    return {"run_id": "run", "invocation_id": invocation, "role": "worker", "session": invocation,
            "memory": 4, "execution_id": "execution-" + invocation, "lease_id": "lease",
            "attempt": 1, "fence": 2, "effect_id": "runtime:" + invocation, "deadline": 9999999999.0}


class Kernel:
    def __init__(self, *identities):
        self.effects = {}
        for item in identities:
            self.effects[item["effect_id"]] = SimpleNamespace(
                **{key: item[key] for key in ("effect_id", "execution_id", "lease_id", "attempt", "fence")},
                name="agent.runtime", request={"invocation_id": item["invocation_id"]}, state="performing",
                recovery_id=None, recovery_decision=None, resolved_at=None, indeterminate_at=None)

    def get_effect(self, effect_id):
        return self.effects[effect_id]


def guard_host(root):
    store = AgentStore(Path(root) / "control.sqlite3")
    row = store.accept("request", "worker", "v", agent_defaults(), "x", "x")
    item = identity(row["invocation_id"])
    native = NativeOwnershipLedger(store, Path(root) / "receipts")
    ledger = ResourceOwnershipLedger(store, native, "old-host", CAPACITY)
    ledger.reserve(item)
    native_identity = {key: item[key] for key in ("invocation_id", "execution_id", "lease_id", "attempt", "fence", "effect_id", "deadline")}
    operation = native.prepare(native_identity)
    Path(root, "identity").write_text(__import__("json").dumps(item))
    host, child = socket.socketpair()
    marker = str(Path(root) / "child")
    child_code = 'import os,time; os.setsid(); open(%r,"w").write(str(os.getpid())); time.sleep(60)' % marker
    server_code = 'import subprocess,sys,time; subprocess.Popen([sys.executable,"-c",%r]); time.sleep(60)' % child_code
    subprocess.Popen([sys.executable, "-m", "dispatcher_sdk.agents.native_guard", str(child.fileno()),
                      sys.executable, "-c", server_code], pass_fds=(child.fileno(),),
                     stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    child.close()
    host.settimeout(5)
    _send(host, operation)
    if _read_message(host) != {"ready": True}:
        os._exit(19)
    native.authorize(operation["operation_id"], native_identity)
    _send(host, {"start": True})
    until = time.monotonic() + 10
    while not Path(marker).exists() and time.monotonic() < until:
        time.sleep(.02)
    os._exit(17 if Path(marker).exists() else 18)


class ResourceOwnershipTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.store = AgentStore(self.root / "control.sqlite3")
        self.native = NativeOwnershipLedger(self.store, self.root / "receipts")

    def ledger(self, host="old", capacity=CAPACITY):
        return ResourceOwnershipLedger(self.store, self.native, host, capacity)

    def pool(self):
        return AdmissionPool(2, role_limits={"worker": 2}, memory_capacity=10)

    def test_empty_restoration_does_not_contend_with_writer(self):
        import sqlite3
        ledger = self.ledger()
        pool = self.pool()
        self.assertEqual(ledger.restore(pool, Kernel()), [])
        writer = sqlite3.connect(self.store.path)
        try:
            writer.execute('BEGIN IMMEDIATE')
            # A fresh host has no previous owners to reconcile. Its pump must
            # not request a write lock merely to discover that again.
            with self.store._caller_control_deadline(time.monotonic() + .1):
                self.assertEqual(ledger.reconcile(pool, Kernel()), [])
            self.assertTrue(writer.in_transaction)
        finally:
            writer.rollback()
            writer.close()

    def test_unknowns_restore_even_over_capacity_and_reconcile_late(self):
        old = self.ledger()
        items = [identity(str(index)) for index in range(3)]
        for item in items:
            old.reserve(item)
        kernel = Kernel(*items)
        pool = self.pool()
        new = self.ledger("new")
        self.assertEqual(new.restore(pool, kernel), ["0", "1", "2"])
        with self.assertRaises(AdmissionCancelled):
            pool.acquire("other", "worker", session="other", memory=1,
                         deadline=time.monotonic() + .1, active=lambda: True)
        kernel.effects[items[0]["effect_id"]].state = "committed"
        kernel.effects[items[1]["effect_id"]].state = "committed"
        self.assertEqual(new.reconcile(pool, kernel), ["0", "1"])
        pool.acquire("other", "worker", session="other", memory=1,
                     deadline=time.monotonic() + 1, active=lambda: True)
        self.assertEqual(new.reconcile(pool, kernel), [])

    def test_host_capacity_exact_identity_and_current_host_quiescence(self):
        item = identity()
        old = self.ledger()
        old.reserve(item)
        old.reserve(item)
        with self.assertRaises(AgentConflictError):
            old.reserve({**item, "memory": 5})
        with self.assertRaises(AgentConflictError):
            self.ledger("new", {**CAPACITY, "memory": 20}).restore(self.pool(), Kernel(item))
        effect = Kernel(item)
        effect.effects[item["effect_id"]].state = "committed"
        with self.assertRaises(ResourceCleanupUnknownError):
            old.release(item, effect, quiescent=False)
        self.assertEqual(old.release(item, effect, quiescent=True)["kind"], "ordinary_runtime_commit")
        self.assertEqual(self.ledger("new").restore(self.pool(), effect), [])

    def test_current_host_receipt_does_not_automatically_release_live_owner(self):
        item = identity()
        owner = self.ledger()
        owner.reserve(item)
        kernel = Kernel(item)
        kernel.effects[item["effect_id"]].state = "committed"
        pool = self.pool()
        self.assertEqual(owner.restore(pool, kernel), [item["invocation_id"]])
        self.assertEqual(owner.reconcile(pool, kernel), [])
        self.assertEqual(owner.release(item, kernel, quiescent=True)["kind"], "ordinary_runtime_commit")
        pool.release(item["invocation_id"], cleanup_confirmed=True)

    def test_absent_effect_and_indeterminate_current_host(self):
        one, two = identity("one"), identity("two")
        old = self.ledger()
        old.reserve(one)
        old.reserve(two)
        kernel = Kernel(two)
        pool = self.pool()
        new = self.ledger("new")
        self.assertEqual(new.restore(pool, kernel), ["two"])
        new.reserve({**one, "lease_id": "new-lease", "attempt": 2, "fence": 3})
        self.assertEqual(new.reconcile(pool, kernel), [])
        with self.assertRaises(AgentConflictError):
            new.release(two, kernel, quiescent=True)

    @unittest.skipUnless(sys.platform.startswith("linux"), "Linux subreaper required")
    def test_real_guard_receipt_after_host_crash_releases_indeterminate(self):
        command = 'import sys; sys.path.insert(0,sys.argv[1]); from test_agents_resource_ownership import guard_host; guard_host(sys.argv[2])'
        host = subprocess.Popen([sys.executable, "-c", command, str(Path(__file__).resolve().parent), str(self.root)])
        self.assertEqual(host.wait(20), 17)
        import json
        item = json.loads((self.root / "identity").read_text())
        kernel = Kernel(item)
        new = self.ledger("new")
        pool = self.pool()
        new.restore(pool, kernel)
        until = time.monotonic() + 10
        while time.monotonic() < until:
            new.reconcile(pool, kernel)
            with self.store.transaction() as db:
                state = db.execute("SELECT state FROM agent_resource_ownership WHERE invocation_id=?", (item["invocation_id"],)).fetchone()[0]
            if state == "released":
                break
            time.sleep(.05)
        self.assertEqual(state, "released")
        self.assertEqual(kernel.effects[item["effect_id"]].state, "performing")
        pool.acquire("another", "worker", session="another", memory=4,
                     deadline=time.monotonic() + 1, active=lambda: True)


if __name__ == "__main__":
    unittest.main()
