"""Shared concurrency interleaving, ephemeral PostgreSQL, and I1-I5 invariant harness."""

from __future__ import annotations

import atexit
from collections.abc import Callable, Iterator
from contextlib import contextmanager
import hashlib
import os
from pathlib import Path
import shutil
import socket
import subprocess
import tempfile
import threading
import time
from typing import Any
from uuid import uuid4

import sqlalchemy as sa

from dispatcher_sdk.core._tables import (
    run_cancel_targets,
    sdk_budgets,
    sdk_intents,
    sdk_invocations,
    sdk_mailbox,
    session_turns,
    state_trigger_outbox,
    wf_effect_claims,
    wf_effects,
    wf_runs,
    wf_snapshots,
    wf_tickets,
    wf_trace,
    wf_waits,
)
from dispatcher_sdk.core.db import DatabaseManager

DEFAULT_PG_IMAGE = os.environ.get("DISPATCHER_TEST_PG_IMAGE", "postgres:16-alpine")


def _replace_db_name(url: str, db_name: str) -> str:
    return sa.engine.make_url(url).set(database=db_name).render_as_string(hide_password=False)


def _find_pg_bin(tool: str) -> str | None:
    found = shutil.which(tool)
    if found:
        return found
    pg_root = Path("/usr/lib/postgresql")
    if pg_root.is_dir():
        for candidate in sorted(pg_root.glob(f"*/bin/{tool}"), reverse=True):
            if os.access(candidate, os.X_OK):
                return str(candidate)
    return None


def _pick_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _resolve_pg_os_user() -> int | None:
    if not hasattr(os, "geteuid") or os.geteuid() != 0:
        return None
    import pwd

    for name in ("postgres", "nobody"):
        try:
            return int(pwd.getpwnam(name).pw_uid)
        except KeyError:
            continue
    return None


class EphemeralPostgresCluster:
    """Lazy session-scoped PostgreSQL cluster (external URL, local pg_ctl, or Docker)."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._started = False
        self._unavailable_reason: str | None = None
        self._container_id: str | None = None
        self._pgdata_dir: Path | None = None
        self._pg_ctl_bin: str | None = None
        self._pg_uid: int | None = None
        self.admin_url: str | None = None
        self._created_dbs: list[str] = []

    def _try_start_local_pg_ctl(self) -> str | None:
        initdb_bin = _find_pg_bin("initdb")
        pg_ctl_bin = _find_pg_bin("pg_ctl")
        if not initdb_bin or not pg_ctl_bin:
            return None

        pg_uid = _resolve_pg_os_user()
        if hasattr(os, "geteuid") and os.geteuid() == 0 and pg_uid is None:
            return None

        base_dir = Path(tempfile.mkdtemp(prefix="sdk-ephem-pg-"))
        data_dir = base_dir / "data"
        sock_dir = base_dir / "sock"
        log_file = base_dir / "postgres.log"
        data_dir.mkdir(mode=0o700)
        sock_dir.mkdir(mode=0o700)
        if pg_uid is not None:
            os.chmod(base_dir, 0o755)
            os.chown(data_dir, pg_uid, -1)
            os.chown(sock_dir, pg_uid, -1)
            log_file.touch()
            os.chown(log_file, pg_uid, -1)

        run_kw: dict[str, Any] = {"capture_output": True, "text": True, "check": False}
        if pg_uid is not None:
            run_kw["user"] = pg_uid
            env = {k: v for k, v in os.environ.items() if not k.startswith("PG")}
            env["HOME"] = str(base_dir)
            run_kw["env"] = env

        init_proc = subprocess.run(
            [
                initdb_bin,
                "-D",
                str(data_dir),
                "-U",
                "sdk",
                "-A",
                "trust",
                "--encoding=UTF8",
                "--locale=C",
                "--no-sync",
            ],
            **run_kw,
        )
        if init_proc.returncode != 0:
            shutil.rmtree(base_dir, ignore_errors=True)
            self._unavailable_reason = f"local initdb failed: {init_proc.stderr.strip()}"
            return None

        port = _pick_free_port()
        pg_opts = (
            f"-F -h 127.0.0.1 -p {port} -k {sock_dir} "
            f"-c synchronous_commit=off -c full_page_writes=off "
            f"-c max_connections=200 -c deadlock_timeout=150ms"
        )
        start_proc = subprocess.run(
            [pg_ctl_bin, "-D", str(data_dir), "-l", str(log_file), "-w", "-t", "20", "-o", pg_opts, "start"],
            **run_kw,
        )
        if start_proc.returncode != 0:
            log_tail = log_file.read_text(encoding="utf-8", errors="replace")[-800:] if log_file.is_file() else ""
            shutil.rmtree(base_dir, ignore_errors=True)
            self._unavailable_reason = f"local pg_ctl start failed: {start_proc.stderr.strip()} {log_tail}"
            return None

        self._pgdata_dir = base_dir
        self._pg_ctl_bin = pg_ctl_bin
        self._pg_uid = pg_uid
        atexit.register(self.stop)

        import psycopg

        base_url = f"postgresql://sdk@127.0.0.1:{port}/postgres"
        admin_url = f"postgresql://sdk@127.0.0.1:{port}/sdk_admin"
        with psycopg.connect(base_url, autocommit=True, connect_timeout=5) as conn:
            with conn.cursor() as cur:
                cur.execute('CREATE DATABASE "sdk_admin"')
        self.admin_url = admin_url
        return self.admin_url

    def ensure_started(self) -> str | None:
        with self._lock:
            if self._started:
                return self.admin_url
            self._started = True
            if os.environ.get("DISPATCHER_DISABLE_PG", "").strip() == "1":
                self._unavailable_reason = "PostgreSQL disabled via DISPATCHER_DISABLE_PG=1"
                return None
            ext_url = os.environ.get("DISPATCHER_TEST_POSTGRES_URL", "").strip()
            if ext_url:
                if ext_url.startswith("postgres://"):
                    ext_url = "postgresql://" + ext_url[len("postgres://") :]
                self.admin_url = ext_url
                return self.admin_url

            local_url = self._try_start_local_pg_ctl()
            if local_url is not None:
                return local_url

            if os.environ.get("DISPATCHER_DISABLE_DOCKER_PG", "").strip() == "1":
                self._unavailable_reason = (
                    self._unavailable_reason or "PostgreSQL disabled via DISPATCHER_DISABLE_DOCKER_PG=1"
                )
                return None

            docker_bin = shutil.which("docker")
            if docker_bin is None:
                self._unavailable_reason = (
                    self._unavailable_reason or "neither pg_ctl nor docker available and DISPATCHER_TEST_POSTGRES_URL unset"
                )
                return None

            inspect = subprocess.run(
                [docker_bin, "image", "inspect", DEFAULT_PG_IMAGE],
                capture_output=True,
                text=True,
                check=False,
            )
            if inspect.returncode != 0:
                self._unavailable_reason = (
                    f"Docker image {DEFAULT_PG_IMAGE!r} not cached locally and DISPATCHER_TEST_POSTGRES_URL unset"
                )
                return None

            run_proc = subprocess.run(
                [
                    docker_bin,
                    "run",
                    "-d",
                    "--rm",
                    "-P",
                    "--tmpfs",
                    "/var/lib/postgresql/data:rw,noexec,nosuid,size=256m",
                    "-e",
                    "POSTGRES_USER=sdk",
                    "-e",
                    "POSTGRES_PASSWORD=sdk",
                    "-e",
                    "POSTGRES_DB=sdk_admin",
                    DEFAULT_PG_IMAGE,
                    "-c",
                    "fsync=off",
                    "-c",
                    "synchronous_commit=off",
                    "-c",
                    "full_page_writes=off",
                    "-c",
                    "max_connections=200",
                    "-c",
                    "deadlock_timeout=150ms",
                ],
                capture_output=True,
                text=True,
                check=False,
            )
            if run_proc.returncode != 0:
                self._unavailable_reason = f"failed to start PostgreSQL: {run_proc.stderr.strip()}"
                return None

            cid = run_proc.stdout.strip()
            self._container_id = cid
            atexit.register(self.stop)

            port_proc = subprocess.run(
                [docker_bin, "port", cid, "5432/tcp"],
                capture_output=True,
                text=True,
                check=False,
            )
            if port_proc.returncode != 0 or not port_proc.stdout.strip():
                self.stop()
                self._unavailable_reason = f"failed to inspect PostgreSQL port: {port_proc.stderr.strip()}"
                return None

            host_port = port_proc.stdout.strip().splitlines()[0].rsplit(":", 1)[-1].strip()
            candidate_url = f"postgresql://sdk:sdk@127.0.0.1:{host_port}/sdk_admin"

            import psycopg

            deadline = time.monotonic() + 20.0
            last_err: Exception | None = None
            while time.monotonic() < deadline:
                try:
                    with psycopg.connect(candidate_url, connect_timeout=2) as conn:
                        with conn.cursor() as cur:
                            cur.execute("SELECT 1")
                            cur.fetchone()
                    self.admin_url = candidate_url
                    return self.admin_url
                except Exception as exc:  # pragma: no cover - startup poll
                    last_err = exc
                    time.sleep(0.1)

            self.stop()
            self._unavailable_reason = f"PostgreSQL container failed readiness check: {last_err}"
            return None

    @property
    def unavailable_reason(self) -> str:
        return self._unavailable_reason or "PostgreSQL test instance unavailable"

    def create_isolated_database(self, prefix: str = "sdk_t") -> str:
        admin = self.ensure_started()
        if admin is None:
            raise RuntimeError(self.unavailable_reason)

        import psycopg
        from psycopg import sql

        db_name = f"{prefix}_{uuid4().hex[:12]}".lower()
        admin_dsn = sa.engine.make_url(admin).set(drivername="postgresql").render_as_string(hide_password=False)
        with psycopg.connect(admin_dsn, autocommit=True) as conn:
            conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(db_name)))
        with self._lock:
            self._created_dbs.append(db_name)
        return _replace_db_name(admin, db_name)

    def drop_isolated_database(self, db_url: str) -> None:
        import psycopg
        from psycopg import sql

        admin = self.admin_url
        db_name = sa.engine.make_url(db_url).database
        if admin is None or db_name not in self._created_dbs:
            return
        admin_dsn = sa.engine.make_url(admin).set(drivername="postgresql").render_as_string(hide_password=False)
        with psycopg.connect(admin_dsn, autocommit=True) as conn:
            conn.execute(sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(db_name)))
        with self._lock:
            self._created_dbs.remove(db_name)

    def stop(self) -> None:
        pg_base = self._pgdata_dir
        self._pgdata_dir = None
        if pg_base is not None:
            data_dir = pg_base / "data"
            if self._pg_ctl_bin and data_dir.is_dir():
                run_kw: dict[str, Any] = {"capture_output": True, "check": False}
                if self._pg_uid is not None:
                    run_kw["user"] = self._pg_uid
                subprocess.run([self._pg_ctl_bin, "-D", str(data_dir), "-m", "immediate", "stop"], **run_kw)
            shutil.rmtree(pg_base, ignore_errors=True)

        cid = self._container_id
        self._container_id = None
        if cid:
            docker_bin = shutil.which("docker")
            if docker_bin:
                subprocess.run([docker_bin, "rm", "-f", cid], capture_output=True, check=False)


class StepGate:
    """Deterministic named event & barrier coordinator with bounded waits."""

    def __init__(self, default_timeout: float = 10.0) -> None:
        self.default_timeout = default_timeout
        self._lock = threading.Lock()
        self._events: dict[str, threading.Event] = {}
        self._barriers: dict[tuple[str, int], threading.Barrier] = {}

    def _event(self, name: str) -> threading.Event:
        with self._lock:
            ev = self._events.get(name)
            if ev is None:
                ev = threading.Event()
                self._events[name] = ev
            return ev

    def mark(self, name: str) -> None:
        self._event(name).set()

    def wait(self, name: str, timeout: float | None = None) -> None:
        eff = self.default_timeout if timeout is None else timeout
        if not self._event(name).wait(eff):
            raise TimeoutError(f"StepGate timed out after {eff:.2f}s waiting for {name!r}")

    def rendezvous(self, name: str, parties: int = 2, timeout: float | None = None) -> int:
        eff = self.default_timeout if timeout is None else timeout
        with self._lock:
            key = (name, parties)
            bar = self._barriers.get(key)
            if bar is None:
                bar = threading.Barrier(parties)
                self._barriers[key] = bar
        return bar.wait(eff)


@contextmanager
def sql_statement_hook(
    sa_engine: sa.Engine,
    predicate: Callable[[str], bool],
    callback: Callable[[str], None],
    *,
    after: bool = False,
    once: bool = True,
) -> Iterator[list[str]]:
    """ deterministically intercept matching SQL statements before or after execution."""
    matched: list[str] = []
    fired = False
    fire_lock = threading.Lock()
    event_name = "after_execute" if after else "before_execute"

    def _listener(_conn: Any, clauseelement: Any, *_rest: Any) -> None:
        nonlocal fired
        sql = str(clauseelement)
        if not predicate(sql):
            return
        with fire_lock:
            matched.append(sql)
            if once and fired:
                return
            fired = True
        callback(sql)

    sa.event.listen(sa_engine, event_name, _listener)
    try:
        yield matched
    finally:
        sa.event.remove(sa_engine, event_name, _listener)


_VALID_INTENT_STATES = frozenset(
    {
        "not_launched",
        "retry_authorized",
        "performing",
        "completed",
        "cancelled_prelaunch",
        "indeterminate",
        "recovery_required",
        "resolved_succeeded",
        "resolved_failed",
    }
)
_TERMINAL_INV_STATES = frozenset({"succeeded", "failed", "cancelled"})


def assert_sdk_invariants(
    db: DatabaseManager,
    *,
    blobs: Any = None,
    git: Any = None,
    app: Any = None,
    verify_blob_hashes: bool = True,
) -> dict[str, int]:
    """Audit persisted state across all core/workflow/agent tables against Invariants I1-I5."""
    counts: dict[str, int] = {}
    with db.connect() as conn:
        runs = {str(r["run_id"]): dict(r) for r in conn.execute(sa.select(wf_runs)).mappings()}
        tickets = [dict(r) for r in conn.execute(sa.select(wf_tickets)).mappings()]
        snapshots = [dict(r) for r in conn.execute(sa.select(wf_snapshots)).mappings()]
        waits = [dict(r) for r in conn.execute(sa.select(wf_waits)).mappings()]
        traces = [dict(r) for r in conn.execute(sa.select(wf_trace)).mappings()]
        effects = [dict(r) for r in conn.execute(sa.select(wf_effects)).mappings()]
        effect_claims = [dict(r) for r in conn.execute(sa.select(wf_effect_claims)).mappings()]
        cancel_targets = [dict(r) for r in conn.execute(sa.select(run_cancel_targets)).mappings()]
        intents = [dict(r) for r in conn.execute(sa.select(sdk_intents)).mappings()]
        invocations = {str(r["invocation_id"]): dict(r) for r in conn.execute(sa.select(sdk_invocations)).mappings()}
        budgets = {str(r["scope_id"]): dict(r) for r in conn.execute(sa.select(sdk_budgets)).mappings()}
        mailbox = [dict(r) for r in conn.execute(sa.select(sdk_mailbox)).mappings()]
        outbox = [dict(r) for r in conn.execute(sa.select(state_trigger_outbox)).mappings()]
        turns = [dict(r) for r in conn.execute(sa.select(session_turns)).mappings()]

    counts["runs"] = len(runs)
    counts["tickets"] = len(tickets)
    counts["snapshots"] = len(snapshots)
    counts["invocations"] = len(invocations)

    # --- I1: Generation & epoch isolation ---
    for rid, run in runs.items():
        assert int(run["revision"]) >= 0, f"I1 violated: negative revision on run {rid}"
        assert int(run["driver_epoch"] or 0) >= 0, f"I1 violated: negative driver_epoch on run {rid}"
        assert int(run["reopen_epoch"] or 0) >= 0, f"I1 violated: negative reopen_epoch on run {rid}"

    for ct in cancel_targets:
        rid = str(ct["run_id"])
        assert rid in runs, f"I1 violated: orphan run_cancel_targets row for unknown run {rid}"
        cur_epoch = int(runs[rid]["reopen_epoch"] or 0)
        ct_epoch = int(ct["reopen_epoch"])
        assert ct_epoch <= cur_epoch, f"I1 violated: cancel target epoch {ct_epoch} > run reopen_epoch {cur_epoch}"
        inv = invocations.get(str(ct["invocation_id"]))
        if inv is not None and ct_epoch == cur_epoch and runs[rid]["status"] == "cancelled":
            assert int(inv["cancel_requested"]) == 1, (
                f"I1/I5 violated: frozen cancel target {ct['invocation_id']} missing cancel_requested=1"
            )

    # --- I2: Side-effect recoverability & claim exclusivity ---
    settled_effect_keys = {(str(e["run_id"]), str(e["effect_key"])) for e in effects}
    for cl in effect_claims:
        key = (str(cl["run_id"]), str(cl["effect_key"]))
        if cl["error"] is None:
            assert key not in settled_effect_keys, (
                f"I2 violated: effect {key} has both an active wf_effect_claims row and a settled wf_effects row"
            )

    for it in intents:
        assert str(it["state"]) in _VALID_INTENT_STATES, f"I2 violated: invalid intent state {it['state']!r}"
        assert int(it["attempt"]) >= 1 and int(it["fence"]) >= 1, f"I2 violated: non-positive fence in {it}"

    # --- I3: Reference & history consistency ---
    snap_by_key = {(str(s["run_id"]), str(s["ticket_id"]), int(s["rev"])): s for s in snapshots}
    for tk in tickets:
        rid, tid = str(tk["run_id"]), str(tk["ticket_id"])
        assert rid in runs, f"I3 violated: ticket {tid} references missing run {rid}"
        assert int(tk["settled_rev"]) <= int(tk["current_rev"]), (
            f"I3 violated: ticket {tid} settled_rev {tk['settled_rev']} > current_rev {tk['current_rev']}"
        )
        if tk["state"] == "settled":
            assert int(tk["settled_rev"]) == int(tk["current_rev"]) >= 1, (
                f"I3 violated: settled ticket {tid} has mismatched revs {tk['settled_rev']} vs {tk['current_rev']}"
            )
            assert (rid, tid, int(tk["settled_rev"])) in snap_by_key, (
                f"I3 violated: settled ticket {tid} v{tk['settled_rev']} missing wf_snapshots row"
            )

    for snap in snapshots:
        arts = snap["artifacts_json"] or {}
        if blobs is not None and isinstance(arts, dict):
            for name, meta in arts.items():
                if isinstance(meta, dict) and isinstance(meta.get("sha256"), str):
                    sha = meta["sha256"]
                    assert blobs.exists(sha), (
                        f"I3 violated: snapshot ({snap['run_id']}, {snap['ticket_id']}, v{snap['rev']}) "
                        f"artifact {name!r} blob {sha} missing on disk"
                    )
                    if verify_blob_hashes:
                        raw = blobs.get_bytes(sha)
                        assert hashlib.sha256(raw).hexdigest() == sha, f"I3 violated: corrupt blob {sha}"
        gc_doc = snap["git_commit_json"]
        if git is not None and isinstance(gc_doc, dict):
            assert gc_doc.get("repo_id") == git.repo_id, (
                f"I3 violated: snapshot repo_id {gc_doc.get('repo_id')!r} != GitStore repo_id {git.repo_id!r}"
            )
            for field in ("base_sha", "head_sha"):
                sha = gc_doc.get(field)
                if sha:
                    proc = subprocess.run(
                        ["git", "--git-dir", str(git.repo_path), "cat-file", "-e", f"{sha}^{{commit}}"],
                        capture_output=True,
                        check=False,
                    )
                    assert proc.returncode == 0, f"I3 violated: missing git commit {field}={sha} in {git.repo_path}"

    # --- I4: Resource & ownership invariants ---
    for sid, b in budgets.items():
        used = b["used_json"] or {}
        reserved = b["reserved_json"] or {}
        limits = b["limits_json"] or {}
        for metric, val in used.items():
            assert val >= 0, f"I4 violated: negative budget used[{metric}]={val} on scope {sid}"
            lim = limits.get(metric)
            if isinstance(lim, (int, float)) and lim > 0:
                assert val <= lim, f"I4 violated: budget used[{metric}]={val} exceeded limit {lim} on scope {sid}"
        for metric, val in reserved.items():
            assert val >= 0, f"I4 violated: negative budget reserved[{metric}]={val} on scope {sid}"
        parent_id = b["parent_scope_id"]
        if parent_id is not None and parent_id in budgets:
            assert b["root_run_id"] == budgets[parent_id]["root_run_id"], (
                f"I4 violated: scope {sid} root_run_id mismatch with parent {parent_id}"
            )

    for tr in turns:
        assert int(tr["generation"]) >= 0, f"I4 violated: negative session_turns generation {tr}"

    # --- I5: Linked-state atomicity ---
    open_waits_by_run: dict[str, list[str]] = {}
    for w in waits:
        if w["state"] == "open":
            open_waits_by_run.setdefault(str(w["run_id"]), []).append(str(w["wait_key"]))

    active_tickets_by_run: dict[str, list[str]] = {}
    for tk in tickets:
        if tk["state"] in ("pending", "running", "waiting", "supervising"):
            active_tickets_by_run.setdefault(str(tk["run_id"]), []).append(str(tk["ticket_id"]))

    trace_types_by_run: dict[str, set[str]] = {}
    for tr in traces:
        trace_types_by_run.setdefault(str(tr["run_id"]), set()).add(str(tr["event_type"]))

    for rid, run in runs.items():
        st = str(run["status"])
        if st in ("succeeded", "cancelled"):
            assert not open_waits_by_run.get(rid), (
                f"I5 violated: {st} run {rid} still has open waits {open_waits_by_run.get(rid)}"
            )
        if st == "cancelled":
            assert not active_tickets_by_run.get(rid), (
                f"I5 violated: cancelled run {rid} still has active tickets {active_tickets_by_run.get(rid)}"
            )
            assert trace_types_by_run.get(rid, set()) & {"run_cancelled", "run_finished"}, (
                f"I5 violated: cancelled run {rid} missing run_cancelled/run_finished trace"
            )
        elif st in ("succeeded", "failed", "parked_action_required"):
            assert "run_finished" in trace_types_by_run.get(rid, set()), (
                f"I5 violated: {st} run {rid} missing run_finished trace"
            )

    for m in mailbox:
        mst = str(m["state"])
        if mst in ("pending", "delivered"):
            assert m["claim_token"] is None, f"I5 violated: mailbox {m['msg_id']} in {mst} still holds claim_token"
        elif mst == "delivering":
            assert m["claim_token"] is not None, f"I5 violated: delivering mailbox {m['msg_id']} missing claim_token"

    if app is not None:
        outbox_sources = {(str(o["source_invocation_id"]), str(o["target_role"])) for o in outbox}
        expected_targets: dict[tuple[str, str], list[str]] = {}
        for target_role, acfg in app._agents.items():
            trig = acfg.get("trigger") or {}
            if trig.get("mode") == "state":
                for ev in trig.get("events", ()):
                    src_role, src_state = str(ev).split(".", 1)
                    expected_targets.setdefault((src_role, src_state), []).append(target_role)
        for iid, inv in invocations.items():
            if inv.get("application_key", "") != app.application_key:
                continue
            st = str(inv["state"])
            if st in _TERMINAL_INV_STATES:
                for target_role in expected_targets.get((str(inv["agent"]), st), ()):
                    assert (iid, target_role) in outbox_sources, (
                        f"I5 violated: terminal invocation {iid} ({inv['agent']}.{st}) missing state_trigger_outbox "
                        f"row for subscriber {target_role!r}"
                    )

    return counts
