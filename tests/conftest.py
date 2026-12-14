"""Pytest session hooks and dual-backend fixtures for SQLite and ephemeral Docker PostgreSQL."""

from __future__ import annotations

from collections.abc import Iterator
import os
from pathlib import Path
import random
import sys

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))

from _concurrency_harness import EphemeralPostgresCluster  # noqa: E402
from dispatcher_sdk.core.db import DatabaseManager  # noqa: E402

_PG_CLUSTER = EphemeralPostgresCluster()
_USER_PROVIDED_PG_URL = os.environ.get("DISPATCHER_TEST_POSTGRES_URL")
_ACTIVE_ISOLATED_URLS: dict[str, tuple[str | None, str]] = {}
_SHUFFLE_SEED = os.environ.get("DISPATCHER_TEST_SHUFFLE_SEED", "").strip()
_BACKEND_FILTER = os.environ.get("DISPATCHER_BACKEND_FILTER", "").strip().lower()


def pytest_configure(config: pytest.Config) -> None:
    config.addinivalue_line("markers", "postgresql: test requires a live PostgreSQL server")


def pytest_report_header(config: pytest.Config) -> str | None:
    del config
    parts: list[str] = []
    if _BACKEND_FILTER:
        parts.append(f"dispatcher backend filter: {_BACKEND_FILTER}")
    if _SHUFFLE_SEED:
        parts.append(f"dispatcher shuffle seed: {_SHUFFLE_SEED}")
    return " | ".join(parts) if parts else None


def _item_uses_live_postgres(item: pytest.Item) -> bool:
    if item.get_closest_marker("postgresql") is not None:
        return True
    fixturenames = getattr(item, "fixturenames", ())
    if "pg_database" in fixturenames or "pg_url" in fixturenames:
        return True
    if "dual_backend_db" in fixturenames:
        callspec = getattr(item, "callspec", None)
        if callspec is not None and callspec.params.get("dual_backend_db") == "postgresql":
            return True
    return False


@pytest.hookimpl(tryfirst=True)
def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    """Tag live-PostgreSQL items, apply DISPATCHER_BACKEND_FILTER, and optionally shuffle order."""
    for item in items:
        if _item_uses_live_postgres(item):
            item.add_marker(pytest.mark.postgresql)

    if _BACKEND_FILTER == "sqlite":
        kept: list[pytest.Item] = []
        deselected: list[pytest.Item] = []
        for item in items:
            if _item_uses_live_postgres(item):
                deselected.append(item)
            else:
                kept.append(item)
        if deselected:
            config.hook.pytest_deselected(items=deselected)
            items[:] = kept

    if _SHUFFLE_SEED:
        random.Random(_SHUFFLE_SEED).shuffle(items)


def pytest_runtest_setup(item: pytest.Item) -> None:
    """Automatically provision an isolated PostgreSQL DB before any `pg_database` fixture runs."""
    fixturenames = getattr(item, "fixturenames", ())
    if "pg_database" not in fixturenames or _USER_PROVIDED_PG_URL:
        return
    admin = _PG_CLUSTER.ensure_started()
    if admin is None:
        return
    isolated_url = _PG_CLUSTER.create_isolated_database()
    prev = os.environ.get("DISPATCHER_TEST_POSTGRES_URL")
    os.environ["DISPATCHER_TEST_POSTGRES_URL"] = isolated_url
    _ACTIVE_ISOLATED_URLS[item.nodeid] = (prev, isolated_url)


def pytest_runtest_teardown(item: pytest.Item, nextitem: pytest.Item | None) -> None:
    del nextitem
    entry = _ACTIVE_ISOLATED_URLS.pop(item.nodeid, None)
    if entry is None:
        return
    prev, isolated_url = entry
    if prev is None:
        os.environ.pop("DISPATCHER_TEST_POSTGRES_URL", None)
    else:
        os.environ["DISPATCHER_TEST_POSTGRES_URL"] = prev
    _PG_CLUSTER.drop_isolated_database(isolated_url)


def pytest_sessionfinish(session: pytest.Session, exitstatus: int) -> None:
    del session, exitstatus
    _PG_CLUSTER.stop()


@pytest.fixture(scope="session")
def pg_cluster() -> Iterator[EphemeralPostgresCluster]:
    yield _PG_CLUSTER


@pytest.fixture
def pg_url(pg_cluster: EphemeralPostgresCluster) -> Iterator[str]:
    admin = pg_cluster.ensure_started()
    if admin is None:
        pytest.skip(pg_cluster.unavailable_reason)
    isolated_url = pg_cluster.create_isolated_database()
    try:
        yield isolated_url
    finally:
        pg_cluster.drop_isolated_database(isolated_url)


@pytest.fixture(params=["sqlite", "postgresql"])
def dual_backend_db(
    request: pytest.FixtureRequest, tmp_path: Path, pg_cluster: EphemeralPostgresCluster
) -> Iterator[DatabaseManager]:
    backend = str(request.param)
    state_dir = tmp_path / f"state_{backend}"
    if backend == "sqlite":
        db = DatabaseManager(state_dir, enable_dbos=False)
        try:
            yield db
        finally:
            db.close()
        return

    admin = pg_cluster.ensure_started()
    if admin is None:
        pytest.skip(pg_cluster.unavailable_reason)
    isolated_url = pg_cluster.create_isolated_database()
    db = DatabaseManager(state_dir, database_url=isolated_url, enable_dbos=False)
    try:
        yield db
    finally:
        db.close()
        pg_cluster.drop_isolated_database(isolated_url)
