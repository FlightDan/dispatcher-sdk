"""In-process DBOS dispatch domains, including the default legacy route."""
from __future__ import annotations

import threading
from typing import TYPE_CHECKING
if TYPE_CHECKING:
    from .app import AgentApp

_ACTIVE_APPS_LOCK = threading.RLock()
_ACTIVE_APPS_BY_URL: dict[tuple[str, str], list[AgentApp]] = {}


def unregister(app: AgentApp) -> None:
    with _ACTIVE_APPS_LOCK:
        key = (app.db.target.url, app.application_key)
        instances = _ACTIVE_APPS_BY_URL.get(key, [])
        if app in instances:
            instances.remove(app)
        if not instances:
            _ACTIVE_APPS_BY_URL.pop(key, None)


def register(app: AgentApp) -> None:
    with _ACTIVE_APPS_LOCK:
        instances = _ACTIVE_APPS_BY_URL.setdefault((app.db.target.url, app.application_key), [])
        if any(other._spec_dict != app._spec_dict for other in instances):
            raise ValueError("different AgentApp configurations require distinct application_key values")
        instances.append(app)


def active(db_url: str, key: str) -> AgentApp | None:
    with _ACTIVE_APPS_LOCK:
        instances = _ACTIVE_APPS_BY_URL.get((db_url, key), [])
        return next((candidate for candidate in reversed(instances) if not candidate._closed), None)
