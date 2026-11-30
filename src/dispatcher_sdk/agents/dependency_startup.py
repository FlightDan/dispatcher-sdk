"""Dependency storage startup helpers for an exclusively locked Agent host.

The caller owns the existing OS host lock throughout preflight, open, activation
and host lifetime. These helpers cannot check that ownership.
"""
from __future__ import annotations

import os
from pathlib import Path

from . import dependency_delivery as delivery
from .dependency_producer import terminal_event_hook
from .store import AgentStore


def preflight(path):
    """Return True only when the sidecar is absent; inspect existing read-only."""
    path = Path(path)
    try:
        path.lstat()
    except FileNotFoundError:
        return True
    delivery.preflight_dependency_store(path)
    return False


def open_store(path, *, fresh):
    """Open an existing verified store or initialize a genuinely new one.

    The host lock must exclude competing creators. Fresh core and dependency
    schema changes commit in AgentStore's same initialization transaction.
    A failed creation can leave an empty file, which later preflight rejects.
    """
    if type(fresh) is not bool:
        raise ValueError('fresh must be a bool returned by preflight')
    path = Path(path).absolute()
    if fresh:
        # O_EXCL prevents a stale 'fresh' observation from initializing an
        # existing, possibly empty or incomplete, user sidecar.
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY | getattr(os, 'O_NOFOLLOW', 0), 0o600)
        os.close(fd)
        return AgentStore(path, _initialize=delivery.initialize_dependency_store)
    if preflight(path):
        raise delivery.DependencyDeliveryError('existing control store disappeared before open')
    return AgentStore(path)


def activate(store):
    """Commit a host epoch, then enable mode enforcement and terminal capture.

    Only the active host holding its exclusive OS lock may call this. The epoch
    must remain private until the commit is confirmed. A failed or uncertain
    commit must abort host startup; a later host rotates a new epoch.
    """
    if store._dependency_plan_modes or store._terminal_hook is not None:
        raise delivery.DependencyDeliveryError('dependency store is already active')
    hook = terminal_event_hook(store)
    with store.transaction() as db:
        delivery._validate(db)
        delivery.validate_plan_modes(db)
        epoch = delivery.begin_host_epoch(db)
    store._terminal_hook = hook
    store._dependency_plan_modes = True
    return epoch
