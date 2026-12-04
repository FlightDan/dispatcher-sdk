"""Portable native A12/A13 witnesses; preserve raw evidence outside fixtures."""
import json
from itertools import count
import os
from pathlib import Path
import sys
import tempfile
import threading
import time
import traceback
import unittest

import dispatcher_sdk
from dispatcher_sdk import ObservationOptions, StallPolicy
from dispatcher_sdk.execution_kernel import CASConflictError, Kernel


_snapshot_sequence = count()


def open_snapshot(path):
    path = Path(path)
    generations = path.with_name(path.name + ".snapshots")
    try:
        latest = max((candidate for candidate in generations.iterdir()
                      if candidate.suffix == ".json"), default=path)
    except FileNotFoundError:
        latest = path
    return latest.open(encoding="utf-8")


def publish_snapshot(path, value):
    # Each path has one producer with its original 8-second execution window
    # and a .01-second child output cadence. Retain their finite generations
    # so readers never race deletion or replace an open Windows destination.
    path = Path(path)
    generations = path.with_name(path.name + ".snapshots")
    generations.mkdir(exist_ok=True)
    destination = generations / f"{next(_snapshot_sequence):020d}.json"
    write_json(destination, value)


def write_json(path, value):
    path = Path(path)
    temporary = path.with_suffix(path.suffix + ".pending")
    temporary.write_text(json.dumps(value, default=str), encoding="utf-8")
    temporary.replace(path)


def quiet_pressure_handler(payload, context):
    root = Path(payload["root"])
    write_json(root / "entered.json", {"pid": os.getpid(), "at": time.time(),
        "execution_id": context.command.execution_id, "budget": context.budget.to_dict()})
    while not (root / "release").exists():
        if (root / "progress").exists() and not (root / "confirmed.json").exists():
            write_json(root / "confirmed.json", context.activity.progress("actual-new-work"))
        context.activity.heartbeat()
        time.sleep(.03)
    return {"actual_pid": os.getpid()}


quiet_pressure_handler.__execution_kernel_revision__ = "portable-observability-pressure-v1"


class ObservabilityPressureTests(unittest.TestCase):
    def setUp(self):
        evidence_directory = os.environ.get("SDK_ACCEPTANCE_EVIDENCE_DIR")
        if evidence_directory:
            Path(evidence_directory).mkdir(parents=True, exist_ok=True)
        self.root = Path(tempfile.mkdtemp(prefix="sdk-observability-pressure-", dir=evidence_directory))
        self.evidence = {"platform": sys.platform, "interpreter": sys.executable,
            "sdk_import": dispatcher_sdk.__file__, "started_at": time.time(), "records": []}
        self.addCleanup(self.save_evidence)

    def save_evidence(self):
        result = self._outcome.result
        self.evidence["test"] = self.id()
        self.evidence["test_failures"] = [{"test": case.id(), "raw_failure": failure}
            for case, failure in (*result.errors, *result.failures)
            if case.id().startswith(self.id())]
        self.evidence["finished_at"] = time.time()
        write_json(self.root / "evidence.json", self.evidence)
        print("PRESSURE_EVIDENCE " + json.dumps({"path": str(self.root / "evidence.json"),
            "platform": sys.platform, "interpreter": sys.executable,
            "sdk_import": dispatcher_sdk.__file__}), flush=True)

    def wait_for(self, query, predicate=bool, *, seconds=15):
        deadline = time.monotonic() + seconds
        last = None
        while time.monotonic() < deadline:
            last = query()
            if predicate(last):
                return last
            time.sleep(.02)
        self.fail("stage deadline expired: " + repr(last))

    def read_json(self, path):
        try:
            with open_snapshot(path) as reader:
                return json.load(reader)
        except FileNotFoundError:
            return None
        except PermissionError as error:
            native_code = getattr(error, "winerror", None)
            if os.name != "nt" or not (native_code in (5, 32, 33)
                    or (native_code is None and error.errno == 13)):
                raise
            # The caller's existing stage loop owns all retries and its one
            # original deadline. Access/sharing failures remain unknown facts.
            errors = self.evidence.setdefault("snapshot_read_errors", [])
            if len(errors) < 128:
                errors.append({"path": str(path), "at": time.time(),
                    "type": type(error).__name__, "message": str(error),
                    "errno": error.errno, "winerror": native_code,
                    "reason": "native_access_or_sharing_unknown"})
            else:
                self.evidence["snapshot_read_errors_omitted"] = self.evidence.get(
                    "snapshot_read_errors_omitted", 0) + 1
            return None

    def encoded(self, report):
        return len(json.dumps(report, ensure_ascii=False, separators=(",", ":")).encode())

    def test_atomic_snapshot_publication_preserves_open_reader(self):
        path = self.root / "snapshot.json"
        publish_snapshot(path, {"sequence": 1})
        with open_snapshot(path) as reader:
            # An incomplete generation is never a readiness result.
            pending = path.with_name(path.name + ".snapshots") / "99999999999999999999.json.pending"
            pending.write_text('{"sequence":', encoding="utf-8")
            self.assertEqual(self.read_json(path), {"sequence": 1})
            publish_snapshot(path, {"sequence": 2})
            self.assertEqual(json.load(reader), {"sequence": 1})
            self.assertEqual(self.read_json(path), {"sequence": 2})

    def test_native_progress_between_public_recheck_and_sqlite_cancel_commit(self):
        runtime = Kernel.open_sqlite(self.root / "kernel.sqlite3", {"quiet": quiet_pressure_handler},
            isolation_mode="process", observation_options=ObservationOptions(flush_interval=.1))
        self.addCleanup(runtime.close)
        name = "pressure-cas"
        command = runtime.command("quiet", execution_id=name, idempotency_key=name, correlation_id=name,
            payload={"root": str(self.root)}, timeout_seconds=10)
        runtime.submit(command)
        runtime.watch_stall(name, StallPolicy("commit-race", sample_interval=.2, consecutive_windows=3))
        results, errors = [], []

        def drive():
            try:
                results.append(runtime.run_once())
            except BaseException as error:
                errors.append(repr(error))

        driver = threading.Thread(target=drive)
        driver.start()
        self.addCleanup(lambda: driver.join(15))
        self.addCleanup(lambda: (self.root / "release").touch())
        self.wait_for(lambda: self.read_json(self.root / "entered.json"))
        notice = self.wait_for(lambda: runtime.stall_notifications())[0]["payload"]
        original_cancel = runtime.kernel.cancel
        reached = threading.Event()
        permit = threading.Event()
        cancel_errors = []
        cancel_returns = []
        cancel_call = {}

        def barrier_cancel(*args, **kwargs):
            reached.set()
            if not permit.wait(5):
                raise RuntimeError("cancel transaction barrier expired")
            return original_cancel(*args, **kwargs)

        runtime.kernel.cancel = barrier_cancel
        self.addCleanup(lambda: setattr(runtime.kernel, "cancel", original_cancel))

        def dispose():
            cancel_call["began"] = {"wall": time.time(), "monotonic": time.monotonic()}
            try:
                cancel_returns.append(runtime.cancel_if_stalled(notice))
            except BaseException as error:
                cancel_errors.append(error)
            finally:
                cancel_call["finished"] = {"wall": time.time(), "monotonic": time.monotonic()}

        disposer = threading.Thread(target=dispose)
        disposer.start()
        try:
            self.assertTrue(reached.wait(3))
            (self.root / "progress").touch()
            confirmation = self.wait_for(lambda: self.read_json(self.root / "confirmed.json"), seconds=3)
            self.assertEqual(confirmation["state"], "confirmed")
            permit.set()
            disposer.join(3)
            self.assertFalse(disposer.is_alive())
            self.assertEqual(len(cancel_errors), 1)
            self.assertIsInstance(cancel_errors[0], CASConflictError)
            self.assertEqual(runtime.kernel.get(name).state, "running")
            self.evidence.update({"execution_id": name, "notification": notice,
                "confirmed_progress": confirmation, "cancel_error": repr(cancel_errors[0]),
                "after_race": runtime.observe(name), "at": time.time()})
        except BaseException as failure:
            try:
                frames = sys._current_frames()
                record = {"captured": {"wall": time.time(), "monotonic": time.monotonic()},
                    "failure": {"type": type(failure).__name__, "message": str(failure),
                        "traceback": traceback.format_exception(type(failure), failure, failure.__traceback__)},
                    "command": command.to_dict(), "notification": notice,
                    "original_waits": {"reached": 3, "permit": 5, "confirmation": 3,
                        "disposer_join": 3, "disposer_cleanup_join": 5, "driver_cleanup_join": 15},
                    "reached": reached.is_set(), "permit": permit.is_set(),
                    "release_exists": (self.root / "release").exists(),
                    "driver_alive": driver.is_alive(), "disposer_alive": disposer.is_alive(),
                    "driver_results": [None if value is None else value.to_dict() for value in list(results)],
                    "driver_errors": list(errors), "cancel_call": dict(cancel_call),
                    "cancel_returns": [value.to_dict() if callable(getattr(value, "to_dict", None)) else value
                        for value in list(cancel_returns)],
                    "cancel_errors": [{"type": type(error).__name__, "message": str(error),
                        "sqlite_errorcode": getattr(error, "sqlite_errorcode", None),
                        "sqlite_errorname": getattr(error, "sqlite_errorname", None),
                        "traceback": traceback.format_exception(type(error), error, error.__traceback__)}
                        for error in list(cancel_errors)],
                    "threads": [{"name": thread.name, "ident": thread.ident, "alive": thread.is_alive(),
                        "stack": traceback.format_stack(frames[thread.ident]) if thread.ident in frames else []}
                        for thread in threading.enumerate()], "diagnostic_errors": {}}
                self.evidence["race_failure"] = record
                destination = self.root / "commit-race-failure.json"
                write_json(destination, record)

                def optional(name, read):
                    began = time.monotonic()
                    try:
                        record[name] = read()
                    except BaseException as error:
                        record["diagnostic_errors"][name] = {
                            "type": type(error).__name__, "message": str(error)}
                    record.setdefault("diagnostic_reads", {})[name] = {
                        "began": began, "returned": time.monotonic()}

                optional("entered", lambda: self.read_json(self.root / "entered.json"))
                optional("confirmation", lambda: self.read_json(self.root / "confirmed.json"))
                optional("supervision", lambda: runtime.kernel.supervision_status(name, timeout_seconds=.1))
                optional("observation", lambda: runtime.observe(name, timeout=.5))
                write_json(destination, record)
            except BaseException as error:
                try:
                    self.evidence["race_diagnostic_error"] = {
                        "type": type(error).__name__, "message": str(error)}
                except BaseException:
                    pass
            raise
        finally:
            permit.set()
            disposer.join(5)
            runtime.kernel.cancel = original_cancel
            (self.root / "release").touch()
            driver.join(15)
        self.assertEqual(errors, [])
        self.assertEqual(runtime.kernel.get(name).state, "succeeded")


if __name__ == "__main__":
    unittest.main()
