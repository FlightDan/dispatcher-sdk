"""Canonical schema-1 agent defaults, shared by parsing and documentation.

Mappings merge recursively; lists replace. A copy is returned to callers so the
registry cannot be mutated through a configuration instance.
"""
from copy import deepcopy

_DEFAULTS = {
    "tags": [], "soul": None, "prompt": None,
    "runtime": {"name": "opencode", "model": None, "reasoning": None, "fallbacks": []},
    "lifetime": "task",
    "instance": {"mode": "per_task", "key": None},
    "trigger": {"mode": "inputs_ready", "events": [], "interval_seconds": None, "session_key": None},
    "session": {"mode": "problem", "key": None},
    "mailbox": {"capacity": 100, "policy": "queue"},
    "concurrency": {"application": 4, "agent": None, "session": 1},
    "resources": {"memory": {"capacity_bytes": None, "reservation_bytes": None}},
    "access": {"invoke": [], "send": [], "read_artifacts": [], "cancel": [], "resume": []},
    "files": {"mode": "tools", "read": [], "write": [], "shared_read": []},
    "tools": {"shell": False, "mcp": [], "network": False},
    "workspace": {"mode": "private", "path": None, "shared": []},
    "completion": {"mode": "response", "validator": None},
    "output": {"required": [], "declared": {}},
    "budget": {"seconds": 3600, "agent_calls": 64, "model_turns": 128, "tokens": None, "call_depth": 8},
    "recovery": {"technical_retries": 0, "cancel_grace_seconds": 2, "rework": None},
    "supervision": {"enabled": False, "interval_seconds": None, "metrics": [], "diagnostic_agent": None, "actions": []},
    "knowledge": {"read": [], "write": []},
    "service_stop": {"mode": "drain"},
    "dependencies": [], "inputs": {},
}


def agent_defaults():
    """Return a fresh JSON-compatible copy of the schema-1 default registry."""
    return deepcopy(_DEFAULTS)
