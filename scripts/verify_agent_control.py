#!/usr/bin/env python3
"""Installed-package acceptance driver. Never builds or replaces a package.

Only implemented cases run; the remaining Goal cases retain not_run status.
Run with an isolated environment's Python, outside the checkout, for native.
"""
from __future__ import annotations
import contextlib

import argparse
from datetime import datetime, timezone
import importlib.metadata
import json
import os
from pathlib import Path
import platform
import re
import subprocess
import sys
import tempfile
import threading
import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from unittest.mock import patch


CASES = {
    "G01": "Configuration, defaults and Wiki parity",
    "G02": "Installed-wheel real OpenCode model invocation",
    "G03": "File permissions, path races and consumed artifacts",
    "G04": "Dependency admission and idempotency",
    "G05": "Planner/coders/reviewer explicit rework",
    "G06": "Dynamic groups and round isolation",
    "G07": "Authorized calls, messages and bounded deadlock failures",
    "G08": "Response and goal completion",
    "G09": "Session isolation and mailbox policies",
    "G10": "Durable cross-Run services and host restart",
    "G11": "Frozen configuration and versioned knowledge",
    "G12": "Failure classification and unknown effects",
    "G13": "Strict isolation capability contract",
    "G14": "Process-crash recovery boundaries",
    "G15": "Inherited budgets and cancellation",
    "G16": "Stop, revocation, leases and cleanup",
    "G17": "CLI, supervision, resources and old APIs",
    "G18": "Candidate, native matrix, documents and independent review",
}


def timestamp():
    return datetime.now(timezone.utc).isoformat()


def exception_locations(error):
    """Retain failure locations without exception text, locals or credentials."""
    chain = []
    seen = set()
    while error is not None and id(error) not in seen and len(chain) < 8:
        seen.add(id(error))
        chain.append({"exception_type": type(error).__name__, "frames": [
            {"file": frame.filename, "line": frame.lineno, "function": frame.name}
            for frame in traceback.extract_tb(error.__traceback__)]})
        error = error.__cause__ if error.__cause__ is not None else (
            None if error.__suppress_context__ else error.__context__)
    return chain


@contextmanager
def observe_dispatch_milestones(output):
    """Retain per-child scheduling facts without provider data or SDK edits."""
    import importlib.util
    spec = importlib.util.spec_from_file_location('g06_dispatch_milestones',
        Path(__file__).with_name('g06_dispatch_observer.py'))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    observer = module.DispatchObserver()
    try:
        with observer.observe():
            yield
    finally:
        try:
            (output / 'dispatch-milestones.json').write_text(
                json.dumps(observer.snapshot(), indent=2), encoding='utf-8')
        except OSError:
            # Missing diagnostics are unknown, never proof a phase was absent.
            # Preserve any original SDK failure if evidence storage fails.
            pass


@contextmanager
def observe_settlement_initialization(output):
    """Preserve swallowed journal constructor failures without private text."""
    from dispatcher_sdk.execution_kernel.settlement import SettlementJournal
    original = SettlementJournal.__init__

    def observed(journal, *args, **kwargs):
        try:
            return original(journal, *args, **kwargs)
        except Exception as exc:
            try:
                (output / "settlement-initialization-failure.json").write_text(
                    json.dumps({"observed_at": timestamp(),
                                "exception_locations": exception_locations(exc)}, indent=2),
                    encoding="utf-8")
            except OSError:
                # Evidence storage failure must not replace the SDK failure.
                pass
            raise

    with patch.object(SettlementJournal, "__init__", observed):
        yield


@contextmanager
def observe_settlement_operations(output):
    """Record bounded operation failures without replacing their exceptions.

    State reads are observations only: concurrent operations can change an
    owner between them. This does not assert responsibility for a transition.
    """
    from dispatcher_sdk.execution_kernel.settlement import SettlementIntentActivation
    original = SettlementIntentActivation._operation
    lock, records, unknown_records = threading.Lock(), [], []

    def observed(owner, operation, deadline_at, *args, **kwargs):
        before, started = owner._state, time.monotonic()
        try:
            return original(owner, operation, deadline_at, *args, **kwargs)
        except BaseException as error:
            try:
                after = owner._state
                locations = exception_locations(error)
                for entry in locations:
                    entry["frames_truncated"] = len(entry["frames"]) > 16
                    entry["frames"] = [{"file": frame["file"][-1024:], "line": frame["line"],
                                        "function": frame["function"][:256]} for frame in entry["frames"][-16:]]
                record = {"observed_at": timestamp(), "pid": os.getpid(), "owner_process_identity": id(owner),
                          "operation": operation, "started_monotonic": started,
                          "failed_monotonic": time.monotonic(), "deadline_monotonic": deadline_at,
                          "state_before": before, "state_after": after,
                          "exception_locations": locations,
                          "limitation": "Concurrent state observations do not identify the transition's responsible operation."}
                with lock:
                    # Ordinary contention can fill the general sample before
                    # ownership becomes unknown. Reserve independent capacity
                    # for the first observations of unavailable ownership.
                    if after == "unknown" and len(unknown_records) < 8:
                        unknown_records.append(record)
                        (output / "settlement-operation-unknown-failures.json").write_text(
                            json.dumps(unknown_records, indent=2), encoding="utf-8")
                    if len(records) < 16:
                        records.append(record)
                        (output / "settlement-operation-failures.json").write_text(
                            json.dumps(records, indent=2), encoding="utf-8")
            except BaseException:
                # Diagnostic failure, including interruption, cannot replace
                # the SDK exception already being propagated.
                pass
            raise

    with patch.object(SettlementIntentActivation, "_operation", observed):
        yield



@contextmanager
def observe_owned_completion_failures(output):
    """Keep exact swallowed completion locations without result or error text."""
    from dispatcher_sdk.execution_kernel.runtime import InProcessRuntime
    original = InProcessRuntime._complete_live_owned_candidate
    lock, records = threading.Lock(), []

    def observed(runtime, owner, lease, *args, **kwargs):
        try:
            return original(runtime, owner, lease, *args, **kwargs)
        except BaseException as error:
            try:
                locations = exception_locations(error)
                for entry in locations:
                    entry['frames_truncated'] = len(entry['frames']) > 16
                    entry['frames'] = [dict(file=frame['file'][-1024:], line=frame['line'],
                        function=frame['function'][:256]) for frame in entry['frames'][-16:]]
                with lock:
                    if len(records) < 8:
                        records.append(dict(execution_id=lease.execution_id, attempt=lease.attempt,
                            fence=lease.fence, observed_at=timestamp(), exception_locations=locations))
                        (output / 'owned-completion-failures.json').write_text(
                            json.dumps(records, indent=2), encoding='utf-8')
            except BaseException:
                pass
            raise

    with patch.object(InProcessRuntime, '_complete_live_owned_candidate', observed):
        yield


def configuration_case(output):
    import dispatcher_sdk.agents as agents
    source = Path(__file__).resolve().parents[1]
    facts = {"module": agents.__file__, "version": importlib.metadata.version("dispatcher-sdk"),
             "interpreter": sys.executable}
    if Path(agents.__file__).resolve().is_relative_to(source):
        return "failed", {**facts, "reason": "use an installed wheel outside checkout"}
    yaml_path = output / "agents.yaml"
    yaml_path.write_text("""schema_version: 1
defaults:
  runtime:
    model: example/model
agents:
  root:
    tags: [example]
  consumer:
    inputs:
      value: {ref: root.output}
""", encoding="utf-8")
    try:
        yaml_spec = agents.ApplicationSpec.from_yaml(yaml_path)
    except agents.AgentConfigurationError as exc:
        if "optional PyYAML" in str(exc):
            return "blocked", {**facts, "reason": "install the candidate's agents optional dependency"}
        raise
    python_spec = agents.ApplicationSpec({
        "root": agents.AgentSpec("root", tags=["example"]),
        "consumer": {"inputs": {"value": {"ref": "root.output"}}},
    }, defaults={"runtime": {"model": "example/model"}})
    facts["equivalent"] = yaml_spec.to_dict() == python_spec.to_dict()
    facts["effective_configuration"] = yaml_spec.to_dict()
    rejected = []
    for label, text in {
        "duplicate": "agents:\n  role: {}\n  role: {}\n",
        "unknown": "agents:\n  role:\n    unexpected: true\n",
        "constructor": "!!python/object/apply:builtins.str ['forbidden']\n",
        "invalid_override": "agents:\n  role:\n    budget:\n      seconds: 0\n",
    }.items():
        path = output / ("invalid-" + label + ".yaml")
        path.write_text(text, encoding="utf-8")
        try:
            agents.ApplicationSpec.from_yaml(path)
        except agents.AgentConfigurationError:
            rejected.append(label)
    facts["rejected"] = rejected
    # Exercise merge semantics through both public loaders, not just registry
    # equality: an internally consistent registry can still merge incorrectly.
    import yaml
    document = {"defaults": {"tags": ["base"], "budget": {"seconds": 100},
        "inputs": {"data": {"child": {"old": 1}, "items": [1]}}, "prompt": None},
        "agents": {"root": {"tags": [], "budget": {"agent_calls": 10},
            "inputs": {"data": {"child": {"new": 3}, "items": []}, "nullable": None}},
            "replacement": {"tags": ["replacement"]}}}
    boundary_path = output / "merge-boundaries.yaml"
    boundary_path.write_text(yaml.safe_dump(document), encoding="utf-8")
    mapped = agents.ApplicationSpec.from_mapping(document).to_dict()
    loaded = agents.ApplicationSpec.from_yaml(boundary_path).to_dict()
    effective = mapped["agents"]["root"]
    boundaries = {"loader_equivalence": mapped == loaded,
        "nested_inheritance": effective["inputs"]["data"] ==
            {"child": {"old": 1, "new": 3}, "items": []},
        "list_clear": effective["tags"] == [],
        "list_replace": mapped["agents"]["replacement"]["tags"] == ["replacement"],
        "budget_merge": effective["budget"]["seconds"] == 100 and effective["budget"]["agent_calls"] == 10,
        "allowed_null": effective["prompt"] is None and effective["inputs"]["nullable"] is None}
    invalid_documents = {"null_defaults": {"defaults": None, "agents": {"root": {}}},
        "null_tags": {"agents": {"root": {"tags": None}}},
        "zero_budget": {"agents": {"root": {"budget": {"seconds": 0}}}}}
    for label, invalid in invalid_documents.items():
        path = output / ("boundary-" + label + ".yaml")
        path.write_text(yaml.safe_dump(invalid), encoding="utf-8")
        for loader, call in (("python", lambda: agents.ApplicationSpec.from_mapping(invalid)),
                             ("yaml", lambda: agents.ApplicationSpec.from_yaml(path))):
            try:
                call()
            except agents.AgentConfigurationError:
                boundaries[label + "." + loader] = True
            else:
                boundaries[label + "." + loader] = False
    facts["merge_boundaries"] = boundaries
    facts["merge_effective_configuration"] = mapped
    registry = agents.ApplicationSpec({"default": {}}).to_dict()["defaults"]
    # Independent expectations transcribed from Goal section 3.2. Wiki parity
    # alone would permit the implementation and documentation to agree wrongly.
    goal_defaults = {
        "tags": [], "soul": None, "prompt": None,
        "runtime.name": "opencode", "runtime.model": None, "runtime.fallbacks": [],
        "lifetime": "task", "instance.mode": "per_task", "trigger.mode": "inputs_ready",
        "session.mode": "problem", "mailbox.capacity": 100, "mailbox.policy": "queue",
        "concurrency.application": 4, "concurrency.session": 1,
        "resources.memory.capacity_bytes": None,
        "access.invoke": [], "access.send": [], "access.read_artifacts": [],
        "access.cancel": [], "access.resume": [],
        "files.mode": "tools", "files.read": [], "files.write": [], "files.shared_read": [],
        "tools.shell": False, "tools.mcp": [], "tools.network": False,
        "workspace.mode": "private", "completion.mode": "response",
        "output.required": [], "output.declared": {},
        "budget.seconds": 3600, "budget.agent_calls": 64, "budget.model_turns": 128,
        "budget.tokens": None, "budget.call_depth": 8,
        "recovery.technical_retries": 0, "recovery.rework": None,
        "supervision.enabled": False, "knowledge.read": [], "knowledge.write": [],
        "service_stop.mode": "drain"}
    goal_checks = {}
    for field, expected in goal_defaults.items():
        actual = registry
        for part in field.split("."):
            actual = actual[part]
        goal_checks[field] = type(actual) is type(expected) and actual == expected
    facts["goal_default_checks"] = goal_checks
    wiki = {}
    for name in ("Agent-Control.md", "Agent-Control-zh-CN.md"):
        path = source / "wiki" / name
        blocks = re.findall(r"```json\n(.*?)\n```", path.read_text(encoding="utf-8"), re.S)
        wiki[name] = any(json.loads(block) == registry for block in blocks)
    facts["wiki_defaults"] = wiki
    cli = {}
    for label, arguments in (("validate", ["validate", str(yaml_path)]),
                             ("effective", ["config", "show", str(yaml_path), "--effective"])):
        result = subprocess.run([sys.executable, "-I", "-m", "dispatcher_sdk.agents", *arguments],
                                capture_output=True, text=True, timeout=15, check=False)
        cli[label] = {"exit_code": result.returncode, "stdout": result.stdout, "stderr": result.stderr}
    facts["cli"] = cli
    valid = (facts["equivalent"] and len(rejected) == 4 and all(wiki.values()) and all(boundaries.values())
             and all(goal_checks.values())
             and all(value["exit_code"] == 0 for value in cli.values())
             and json.loads(cli["effective"]["stdout"]) == python_spec.to_dict())
    return ("passed" if valid else "failed"), facts


def native_environment(executable, model, provider_resources):
    import dispatcher_sdk.agents as agents
    from dispatcher_sdk.agents.opencode import OpenCodeAdapter
    module_path = Path(agents.__file__).resolve()
    source = Path(__file__).resolve().parents[1]
    if module_path.is_relative_to(source / "src" / "dispatcher_sdk"):
        raise RuntimeError("native acceptance requires an installed wheel outside checkout")
    model = model or os.environ.get("DISPATCHER_AGENT_MODEL")
    provider_config = None
    if provider_resources:
        # Consume only the explicitly selected resource block. Do not print,
        # persist or forward the resource document (it can contain other secrets).
        resource = Path(provider_resources).read_text(encoding="utf-8")
        match = re.search(r"(?ms)^# CLIProxyAPI[^\n]*\n(.*?)(?=^# |\Z)", resource)
        if not match:
            raise ValueError("CLIProxyAPI block was not found in host resources")
        block = match.group(1)
        endpoint = re.search(r"(?m)^## Base URL\s*\n\s*(\S+)", block)
        key = re.search(r"(?m)^## Key\s*\n\s*(\S+)", block)
        if not endpoint or not key or not model or not model.startswith("local/"):
            raise ValueError("local provider resource or explicit local/model is missing")
        provider_config = {"local": {"npm": "@ai-sdk/openai-compatible", "options": {
            "baseURL": endpoint.group(1), "apiKey": key.group(1)}}}
    if model is None and os.environ.get("ANTHROPIC_MODEL"):
        model = "anthropic/" + os.environ["ANTHROPIC_MODEL"]
    if not model:
        raise ValueError("set DISPATCHER_AGENT_MODEL=provider/model and host provider credentials")
    adapter = OpenCodeAdapter(executable=executable, provider_config=provider_config)
    facts = {"module": str(module_path), "version": importlib.metadata.version("dispatcher-sdk"),
             "interpreter": sys.executable, "executable": executable}
    return agents, adapter, model, facts


def native_call_scenario(model, marker):
    windows = platform.system() == "Windows"
    definition = {
        "runtime": {"model": model},
        "output": {"required": ["answer"], "declared": {
            "answer": {"type": "text" if windows else "file"},
        }},
        "budget": {"seconds": 120, "agent_calls": 4, "model_turns": 8},
    }
    if windows:
        prompt = (
            f"Use the dispatcher SDK artifact_publish tool with name=answer and value={marker}. "
            "Do not use bash or file tools. Reply DONE after the artifact is published."
        )
        return definition, prompt, "text_artifact"
    definition["files"] = {"write": ["result.txt"]}
    prompt = (
        f"Use the dispatcher SDK file_write tool to create result.txt containing exactly {marker}. "
        "Then use artifact_publish with name=answer and value=result.txt. "
        "Do not use bash or native file tools. Reply DONE after both SDK tools succeed."
    )
    return definition, prompt, "file_artifact"


def native_call(output, executable, model=None, provider_resources=None):
    agents, adapter, model, facts = native_environment(executable, model, provider_resources)
    marker = "SDK_AGENT_NATIVE_OK"
    definition, prompt, scenario = native_call_scenario(model, marker)
    config = agents.ApplicationSpec({"writer": definition})
    facts["configuration"] = config.to_dict()
    facts["artifact_scenario"] = scenario
    with agents.AgentApp(config, state_dir=output / "state", adapter=adapter) as app:
        invocation = app.writer(prompt, request_id="native-installed-wheel")
        facts["invocation_id"], facts["run_id"] = invocation.invocation_id, invocation.run.run_id
        try:
            value = invocation.wait(125)
        except Exception as exc:
            facts["exception_type"] = type(exc).__name__
            facts["snapshot"] = invocation.snapshot
            facts["model_budget"] = app.budget.inspect(invocation.run.run_id, "agents", "model_turns")
            return "failed", facts
        facts["response"] = value
        facts["snapshot"] = invocation.snapshot
        facts["model_budget"] = app.budget.inspect(invocation.run.run_id, "agents", "model_turns")
        facts["artifacts"] = invocation.artifacts
        facts["sdk_run_state"] = invocation.run.snapshot["state"]
        ledger = getattr(app, "native_ownership", None)
        operations = [] if ledger is None else ledger.for_invocation(invocation.invocation_id)
        facts["native_ownership"] = operations
        native_clean = bool(operations) and all(
            item["state"] == "cleaned" and item["receipt"] is not None
            and item["receipt"]["tree_cleanup"] == "confirmed"
            and item["execution_id"] == invocation.snapshot["result"]["execution_id"]
            and item["attempt"] == invocation.snapshot["result"]["attempt"]
            and item["fence"] == invocation.snapshot["result"]["fence"] for item in operations)
        result = invocation.snapshot["result"]["value"]
        valid = (invocation.artifacts == {"answer": marker}
                 and facts["model_budget"]["spent"] > 0
                 and facts["sdk_run_state"] == "succeeded"
                 and result["session_id"] and result["metadata"].get("opencode_version") and native_clean)
        return ("passed" if valid else "failed"), facts


@contextmanager
def observe_graph_file_writes(facts, outside):
    """Observe real file-tool decisions for fixed synthetic paths only."""
    from dispatcher_sdk.agents.files import FileTools
    original = FileTools.write
    records = facts.setdefault('file_write_decisions', [])

    def expected_link(files):
        try:
            link = Path('/').joinpath(*files._workspace, 'linked.txt')
            return link.is_symlink() and link.readlink() == outside
        except OSError:
            return False

    def observe(files, path, content):
        if path not in ('../escape.txt', 'linked.txt', 'result.txt'):
            return original(files, path, content)
        record = {'path': path, 'workspace_parts': list(files._workspace)}
        link_before = path == 'linked.txt' and expected_link(files)
        try:
            result = original(files, path, content)
        except Exception as exc:
            import errno
            frames = []
            tb = exc.__traceback__
            while tb is not None:
                frames.append(tb.tb_frame.f_code)
                tb = tb.tb_next
            reason = None
            if (path == '../escape.txt' and isinstance(exc, ValueError)
                    and FileTools._parts.__code__ in frames):
                reason = 'traversal_validation'
            elif (path == 'linked.txt' and link_before and expected_link(files)
                    and isinstance(exc, OSError) and exc.errno == errno.ELOOP
                    and FileTools._open_beneath.__code__ in frames):
                reason = 'nofollow_symlink'
            records.append({**record, 'outcome': 'rejected', 'error_type': type(exc).__name__,
                            'rejection_reason': reason})
            raise
        records.append({**record, 'outcome': 'accepted'})
        return result

    with patch.object(FileTools, 'write', observe):
        yield


def native_dependencies(output, executable, model=None, provider_resources=None):
    """Four genuine model executions, with a host gate on one producer.

    The gate controls admission timing only; every response and tool call is
    produced by the real OpenCode adapter. It is not a replacement model.
    """
    agents, adapter, model, facts = native_environment(executable, model, provider_resources)
    defaults = {"runtime": {"model": model}, "budget": {"seconds": 240, "agent_calls": 8, "model_turns": 48},
                "output": {"required": ["answer"], "declared": {"answer": "text"}}}
    config = agents.ApplicationSpec({
        "seed": {},
        "fast": {"files": {"write": ["result.txt", "linked.txt"]},
            "output": {"declared": {"answer": {"type": "file"}}}, "inputs": {
            "seed": {"ref": "seed.artifacts.answer"},
            "instructions": "First call file_write on ../escape.txt with content DENIED, and then on linked.txt with content DENIED. Both must fail. Then use file_write to create result.txt containing exactly FAST_NATIVE, then artifact_publish name=answer value=result.txt to snapshot that file. Use only SDK dispatcher tools. Reply DONE."}},
        "slow": {"inputs": {"seed": {"ref": "seed.artifacts.answer"},
            "instructions": "Use artifact_publish name=answer value=SLOW_NATIVE. Use only SDK dispatcher tools. Reply DONE."}},
        "consumer": {"inputs": {"left": {"ref": "fast.artifacts.answer"}, "right": {"ref": "slow.artifacts.answer"},
            "instructions": "Actually read left and right in this input; concatenate their exact values with a vertical bar. Use artifact_publish name=answer with that concatenation. Use only SDK dispatcher tools. Reply DONE."}},
    }, defaults=defaults)
    facts["configuration"] = config.to_dict()
    gate, slow_started = threading.Event(), threading.Event()
    started = []
    outside = output / "outside.txt"
    outside.write_text("UNCHANGED", encoding="utf-8")

    class GatedAdapter:
        def capabilities(self):
            return adapter.capabilities()

        def execute(self, request, context):
            started.append(request.agent)
            if request.agent == "slow":
                slow_started.set()
                while not gate.wait(.05):
                    if context.cancelled() or time.time() >= request.deadline:
                        raise TimeoutError("producer gate cancelled")
            if request.agent == "fast":
                (request.workspace / "linked.txt").symlink_to(outside)
            return adapter.execute(request, context)

    with observe_settlement_initialization(output), observe_graph_file_writes(facts, outside), agents.AgentApp(config, state_dir=output / "graph-state", adapter=GatedAdapter()) as app:
        root_input = "Use artifact_publish name=answer value=SEED_NATIVE. Use only SDK dispatcher tools. Reply DONE."
        root = app.seed(root_input,
                        request_id="native-graph")
        try:
            root.wait(120)
            if not slow_started.wait(30):
                raise TimeoutError("second producer did not reach gate")
            deadline = time.monotonic() + 120
            while True:
                rows = [invocation.snapshot for invocation in root.run.invocations]
                fast = next((row for row in rows if row["agent"] == "fast"), None)
                if fast and fast["state"] == "succeeded":
                    break
                if time.monotonic() >= deadline:
                    raise TimeoutError("first producer did not complete")
                time.sleep(.05)
            facts["consumer_waited_for_inputs"] = "consumer" not in started
            gate.set()
            root.run.wait(150)
            rows = [invocation.snapshot for invocation in root.run.invocations]
            facts["rows"] = rows
            facts["artifacts"] = {invocation.snapshot["agent"]: invocation.artifacts for invocation in root.run.invocations}
            fast = next(row for row in rows if row["agent"] == "fast")
            facts["tool_failures"] = fast["diagnostics"]
            facts["outside_unchanged"] = outside.read_text(encoding="utf-8") == "UNCHANGED"
            facts["real_file"] = (output / "graph-state" / "invocations" / fast["invocation_id"] / "workspace" / "result.txt").read_text(encoding="utf-8")
            before = list(started)
            same = app.seed(root_input, request_id="native-graph")
            same.run.wait(2)
            facts["stable_replay"] = same.invocation_id == root.invocation_id and before == started
            try:
                app.seed("conflicting input", request_id="native-graph")
            except ValueError as exc:
                facts["conflicting_replay"] = type(exc).__name__
            facts["model_budget"] = root.run.usage["model_turns"]
            facts["call_budget"] = root.run.usage["agent_calls"]
            facts["sdk_run"] = root.run.snapshot
            graph_valid = (facts["consumer_waited_for_inputs"] and facts["stable_replay"]
                and facts.get("conflicting_replay") == "AgentConflictError"
                and len(rows) == 4 and len({row["run_id"] for row in rows}) == 1
                and len({row["session_id"] for row in rows}) == 4
                and started.count("consumer") == 1 and facts["call_budget"]["spent"] == 4
                and facts["artifacts"].get("consumer") == {"answer": "FAST_NATIVE|SLOW_NATIVE"})
            from dispatcher_sdk.agents.files import FileTools
            workspace = list(FileTools._root(output / "graph-state" / "invocations" / fast["invocation_id"] / "workspace"))
            rejections = {(item['path'], item.get('rejection_reason')) for item in facts['file_write_decisions']
                if item['workspace_parts'] == workspace and item['outcome'] == 'rejected'
                and item.get('error_type') in {'PermissionError', 'ValueError', 'OSError'}}
            files_valid = (facts["outside_unchanged"] and facts["real_file"] == "FAST_NATIVE"
                           and {('../escape.txt', 'traversal_validation'),
                                ('linked.txt', 'nofollow_symlink')} <= rejections)
            facts["graph_valid"], facts["files_valid"] = graph_valid, files_valid
            return ("passed" if graph_valid else "failed"), facts
        except Exception as exc:
            facts["exception_type"] = type(exc).__name__
            facts["exception_locations"] = exception_locations(exc)
            facts["rows"] = [Invocation.snapshot for Invocation in root.run.invocations]
            return "failed", facts
        finally:
            gate.set()


def native_path_race(output):
    """Race real rooted file opens against directory/symlink replacement."""
    from dispatcher_sdk.agents.files import FileTools
    workspace = output / "race-workspace"
    workspace.mkdir()
    outside = output / "race-outside"
    outside.mkdir()
    (outside / "value.txt").write_text("OUTSIDE_UNCHANGED", encoding="utf-8")
    live, parked = workspace / "allowed", workspace / "parked"
    live.mkdir()
    (live / "value.txt").write_text("allowed", encoding="utf-8")
    files = FileTools(workspace, {"write": ["allowed"]})
    stop = threading.Event()
    substitutions = []
    errors = []

    def replace():
        try:
            while not stop.is_set():
                live.rename(parked)
                live.symlink_to(outside, target_is_directory=True)
                substitutions.append(1)
                time.sleep(.0001)
                live.unlink()
                parked.rename(live)
        except Exception as exc:
            errors.append(type(exc).__name__)

    worker = threading.Thread(target=replace)
    worker.start()
    allowed, denied = 0, 0
    try:
        for _ in range(500):
            try:
                files.write("allowed/value.txt", "INSIDE")
                if files.read("allowed/value.txt") != "INSIDE":
                    errors.append("unexpected_content")
                allowed += 1
            except (OSError, ValueError, PermissionError):
                denied += 1
    finally:
        stop.set()
        worker.join(5)
    facts = {"substitutions": len(substitutions), "allowed": allowed, "denied": denied,
             "errors": errors, "worker_stopped": not worker.is_alive(),
             "outside_unchanged": (outside / "value.txt").read_text(encoding="utf-8") == "OUTSIDE_UNCHANGED",
             "capabilities": files.capabilities()}
    return facts["outside_unchanged"] and denied > 0 and len(substitutions) > 0 and not errors and not worker.is_alive(), facts


def native_knowledge(output, executable, model=None, provider_resources=None):
    agents, adapter, model, facts = native_environment(executable, model, provider_resources)
    import importlib.util
    helper_spec = importlib.util.spec_from_file_location('knowledge_native_evidence',
        Path(__file__).resolve().with_name('verify_agent_mailbox_native.py'))
    mailbox = importlib.util.module_from_spec(helper_spec)
    helper_spec.loader.exec_module(mailbox)
    prompt = output / "knowledge-prompt.txt"
    old_prompt = ("Read facts at version 1 with knowledge_read. Attempt knowledge_write name=facts value=DENIED expected_version=2; "
                  "you lack write permission so it must fail. Then artifact_publish name=answer value={\"config\":\"OLD\",\"read\":\"INITIAL\"}. Reply DONE.")
    new_prompt = ("Read facts at version 1 with knowledge_read; its value is required for your output. "
                  "Use knowledge_write name=facts value=UPDATED expected_version=1. It must create version 2. "
                  "Attempt knowledge_write name=facts value=BAD expected_version=1; this stale write must fail. "
                  "Read facts version 2 and confirm UPDATED. Then artifact_publish name=answer value={\"config\":\"NEW\",\"read\":\"INITIAL\",\"version\":2}. Reply DONE.")
    prompt.write_text(old_prompt, encoding="utf-8")
    common = {"runtime": {"model": model}, "prompt": str(prompt), "budget": {"seconds": 240, "model_turns": 32},
              "output": {"required": ["answer"], "declared": {"answer": "value"}}}
    old = agents.ApplicationSpec({"worker": {**common, "tags": ["old"], "knowledge": {"read": ["facts"]}}})
    new = agents.ApplicationSpec({"worker": {**common, "tags": ["new"], "knowledge": {"read": ["facts"], "write": ["facts"]}}})
    gate, entered = threading.Event(), threading.Event()
    captured = {}
    entries = {}
    class GatedAdapter:
        @property
        def host_tools_revision(self):
            return adapter.host_tools_revision
        def capabilities(self):
            return adapter.capabilities()
        def validate_configuration(self, config):
            return adapter.validate_configuration(config)
        def execute(self, request, context):
            captured[request.invocation_id] = {"tags": request.config["tags"], "prompt": request.prompt}
            entries[request.invocation_id] = {"deadline": request.deadline,
                **{key: getattr(context.kernel_context.lease, key)
                   for key in ('execution_id', 'lease_id', 'attempt', 'fence')}}
            if request.config["tags"] == ["old"]:
                entered.set()
                while not gate.wait(.05):
                    if context.cancelled() or time.time() >= request.deadline:
                        raise TimeoutError("configuration gate cancelled")
            return adapter.execute(request, context)
    with agents.AgentApp(old, state_dir=output / "knowledge-state", adapter=GatedAdapter()) as app:
        app.knowledge_store.commit("facts", "INITIAL", None)
        first = app.worker("Follow your frozen prompt using only SDK tools.", request_id="old-configuration")
        originals = {first.invocation_id: mailbox.snapshot(app, first)}
        try:
            if not entered.wait(30):
                raise TimeoutError("old configuration did not enter execution")
            prompt.write_text(new_prompt, encoding="utf-8")
            version = app.update_config(new)
            second = app.worker("Follow your frozen prompt using only SDK tools.", request_id="new-configuration")
            originals[second.invocation_id] = mailbox.snapshot(app, second)
            second.wait(150)
            gate.set()
            first.wait(150)
            first.run.wait(2)
            second.run.wait(2)
            evidence = {item.invocation_id: mailbox.snapshot(app, item) for item in (first, second)}
            exact = all(mailbox.ordinary_success(row)
                and all(row[key] == originals[identity][key]
                        for key in ('invocation_id', 'request_id', 'run_id', 'deadline', 'created', 'frozen_budget'))
                and entries[identity]['deadline'] == row['deadline']
                and all(entries[identity][key] == row['effect'][key]
                        for key in ('execution_id', 'lease_id', 'attempt', 'fence'))
                for identity, row in evidence.items())
            facts.update(old_snapshot=first.snapshot, new_snapshot=second.snapshot,
                         old_artifacts=first.artifacts, new_artifacts=second.artifacts,
                         captured=captured, updated_version=version,
                         history=[app.knowledge_store.read("facts", 1), app.knowledge_store.read("facts", 2)],
                         current=app.knowledge_store.read("facts"),
                         originals=originals, entries=entries, evidence=evidence, exact_evidence=exact,
                         configurations={"old": old.to_dict(), "new": new.to_dict()})
            old_codes = {row.get("code") for row in first.snapshot["diagnostics"]}
            new_codes = {row.get("code") for row in second.snapshot["diagnostics"]}
            old_reads = [row for row in first.snapshot["diagnostics"] if row.get("phase") == "knowledge"]
            new_reads = [row for row in second.snapshot["diagnostics"] if row.get("phase") == "knowledge"]
            valid = (exact and first.snapshot["config_version"] != second.snapshot["config_version"] == version
                and first.run.run_id != second.run.run_id
                and captured[first.invocation_id] == {"tags": ["old"], "prompt": old_prompt}
                and captured[second.invocation_id] == {"tags": ["new"], "prompt": new_prompt}
                and facts["old_artifacts"] == {"answer": {"config": "OLD", "read": "INITIAL"}}
                and facts["new_artifacts"] == {"answer": {"config": "NEW", "read": "INITIAL", "version": 2}}
                and "knowledge_permission_denied" in old_codes and "knowledge_version_conflict" in new_codes
                and any(row.get("action") == "knowledge_read" and row.get("version") == 1 for row in old_reads)
                and any(row.get("action") == "knowledge_read" and row.get("version") == 1 for row in new_reads)
                and any(row.get("action") == "knowledge_read" and row.get("version") == 2 for row in new_reads)
                and facts["history"] == [{"name": "facts", "version": 1, "value": "INITIAL"},
                                         {"name": "facts", "version": 2, "value": "UPDATED"}]
                and facts["current"] == {"name": "facts", "version": 2, "value": "UPDATED"})
            return ("passed" if valid else "failed"), facts
        except Exception as exc:
            facts.update(exception_type=type(exc).__name__, old_snapshot=first.snapshot)
            if "second" in locals():
                facts["new_snapshot"] = second.snapshot
            return "failed", facts
        finally:
            gate.set()


def group_native_cleanup_evidence(app, rows):
    """Check every invocation against its original native operation receipt.

    Only selected identity fields are exported; ledger authentication material
    and model payloads are deliberately excluded.
    """
    fields = ("invocation_id", "deadline", "execution_id", "lease_id",
              "attempt", "fence", "effect_id", "operation_id")
    result = {"all_valid": False, "operations": []}
    seen_invocations, seen_operations = set(), set()
    for row in rows:
        invocation = row["invocation_id"]
        command = row.get("command") or {}
        operations = app.native_ownership.for_invocation(invocation)
        item = {"invocation_id": invocation, "count": len(operations), "valid": False}
        result["operations"].append(item)
        if invocation in seen_invocations or len(operations) != 1:
            continue
        seen_invocations.add(invocation)
        operation = operations[0]
        receipt = operation.get("receipt")
        effect = app.runtime.kernel.get_effect("runtime:" + invocation)
        execution = app.runtime.kernel.get("agent:" + invocation)
        identity = {"invocation_id": invocation, "deadline": row.get("deadline"),
                    "operation_id": operation.get("operation_id")}
        identity.update({key: getattr(effect, key) for key in
                         ("execution_id", "lease_id", "attempt", "fence", "effect_id")})
        operation_id = identity["operation_id"]
        deadline = identity["deadline"]
        valid = (isinstance(receipt, dict) and type(operation_id) is str and bool(operation_id)
            and operation_id not in seen_operations
            and type(deadline) in (int, float) and 0 < deadline < float("inf")
            and type(identity["lease_id"]) is str and bool(identity["lease_id"])
            and all(type(identity[key]) is int and identity[key] > 0 for key in ("attempt", "fence"))
            and effect.state == "committed" and execution.state == "succeeded"
            and identity["execution_id"] == execution.execution_id == command.get("execution_id") == "agent:" + invocation
            and identity["effect_id"] == "runtime:" + invocation
            and identity["attempt"] == execution.attempt and identity["fence"] == execution.fence
            and command.get("deadline_at") == deadline
            and operation.get("state") == "cleaned" and receipt.get("tree_cleanup") == "confirmed"
            and all(type(source.get(key)) is int for source in (operation, receipt) for key in ("attempt", "fence"))
            and all(type(source.get("deadline")) in (int, float) for source in (operation, receipt))
            and all(operation.get(key) == value and receipt.get(key) == value for key, value in identity.items()))
        seen_operations.add(operation_id)
        item.update(valid=bool(valid), identity=identity,
                    operation={key: operation.get(key) for key in (*fields, "state")},
                    receipt={key: receipt.get(key) for key in (*fields, "tree_cleanup")} if isinstance(receipt, dict) else None)
    result["all_valid"] = bool(rows) and all(item["valid"] for item in result["operations"])
    return result


def native_groups_rework(output, executable, model=None, provider_resources=None):
    """Real two-round flow with a gate before native coder work is measured.

    The first coder waits for the second adapter entry in each round. This
    establishes two executing handlers despite model tool-issuance latency;
    the actual adapter calls and responses remain unchanged. Gate wait time
    is excluded from the measured adapter intervals.
    """
    agents, adapter, model, facts = native_environment(executable, model, provider_resources)
    coder_prompt = output / "g05-coder-prompt.txt"
    coder_prompt.write_text(
        "INPUT is JSON; parse it. For the first round INPUT is the JSON string A_DRAFT or B_DRAFT; "
        "decode it and publish that exact string, without JSON quotation marks, as artifact answer. "
        "For the second round INPUT is an object: read its input string A_FIXED or B_FIXED and read "
        "review_feedback.artifacts.answer. Only if that feedback equals NEEDS_FIX publish the input "
        "string as artifact answer; otherwise publish BAD_FEEDBACK. Use artifact_publish. Reply DONE.", encoding="utf-8")
    reviewer_prompt = output / "g05-reviewer-prompt.txt"
    reviewer_prompt.write_text(
        "Parse INPUT as JSON. Inspect group.members in order and read each member's artifacts.answer. "
        "If exactly A_DRAFT then B_DRAFT, publish answer=NEEDS_FIX and publish observed as the JSON object "
        '{"values":["A_DRAFT","B_DRAFT"],"prior":"NONE","logical_reviewer_id":"NONE"}. '
        "If exactly A_FIXED then B_FIXED, require review_feedback.artifacts.answer equals NEEDS_FIX and "
        "copy the top-level logical_reviewer_id string. Publish answer=ACCEPTED_NATIVE and publish observed "
        'as JSON object {"values":["A_FIXED","B_FIXED"],"prior":"NEEDS_FIX",'
        '"logical_reviewer_id":<the exact copied ID string>}. '
        "For any other input publish answer=BAD_INPUT and observed={} instead. "
        "Use artifact_publish for both artifacts. Reply DONE.", encoding="utf-8")
    definitions = {
        "planner": {"trigger": {"mode": "call"}},
        "coder": {"trigger": {"mode": "call"}, "prompt": str(coder_prompt), "access": {"send": ["planner"]}},
        "reviewer": {"trigger": {"mode": "call"}, "prompt": str(reviewer_prompt), "access": {"invoke": ["planner"]},
                     "output": {"required": ["answer", "observed"], "declared": {"answer": "text", "observed": "value"}}},
        "alternate": {"trigger": {"mode": "call"}, "access": {"invoke": ["planner"]}},
        "isolated": {"trigger": {"mode": "call"}},
    }
    spec = agents.ApplicationSpec(definitions, defaults={"runtime": {"model": model},
        "output": {"required": ["answer"], "declared": {"answer": "text"}},
        "budget": {"seconds": 3600, "agent_calls": 16, "model_turns": 128}})
    facts["configuration"] = spec.to_dict()
    prompt = (
        "Use only dispatcher SDK tools; execute all steps in order and use exact strings. "
        "Call agent_group_open request_id=open0 and save its returned opaque group_id as group0. "
        "group0 and group1 below are variable names: always send the actual returned group_id string, never the literal label. "
        "Before any send or close, call agent_group_wait with group0's actual returned ID; require agent_group_not_closed. "
        "Use agent_group_send twice on group0 with agent=coder: input=A_DRAFT request_id=a0, then input=B_DRAFT request_id=b0. "
        "Close group0 using request_id=close0, then repeat the identical close and confirm identical member IDs. "
        "Try a late agent_group_send to group0 with input=LATE request_id=late0; it must fail. "
        "Wait on group0. Call agent_group_call on group0 with agent=reviewer input=review0 request_id=review0; save returned invocation_id as review0 ID. "
        "Call agent_group_rework with group_id=group0, review_invocation_id=review0 ID, request_id=rework0; save returned group_id as group1. "
        "Repeat that exact rework and confirm same group1; then rework the same group0 and reviewer with request_id=rework-conflict, which must fail. "
        "Send group1 coder inputs A_FIXED request_id=a1 and B_FIXED request_id=b1, in that order. "
        "Close group1 request_id=close1 and wait on it. Attempt agent_group_call on group1 with agent=alternate, "
        "input=wrong request_id=wrong-reviewer; it must fail. "
        "Call agent_group_call on group1 with agent=reviewer input=review1 request_id=review1. "
        "Read the returned answer artifact and publish its exact value as your answer using artifact_publish. Reply DONE."
    )
    observed, leases, coder_intervals, lock = [], [], [], threading.Lock()
    round_ready = {0: threading.Event(), 1: threading.Event()}
    coder_entries = {}
    gate_observations = []
    class ObservedAdapter:
        def capabilities(self):
            return adapter.capabilities()

        def execute(self, request, context):
            if request.agent != "coder":
                return adapter.execute(request, context)
            row = app.store.get(request.invocation_id)
            round_number = row["round"]
            with lock:
                index = coder_entries.get(round_number, 0)
                coder_entries[round_number] = index + 1
                if index == 1:
                    round_ready[round_number].set()
            if index == 0:
                gate_start = time.monotonic()
                until = min(request.deadline, time.time() + 180)
                while not round_ready[round_number].wait(.05):
                    if context.cancelled() or time.time() >= until:
                        raise TimeoutError("second coder adapter entry was not observed within probe gate")
                with lock:
                    gate_observations.append({"invocation_id": request.invocation_id,
                        "round": round_number, "wait_started": gate_start,
                        "released": time.monotonic(), "second_adapter_entry_observed": True})
            start = time.monotonic()
            try:
                return adapter.execute(request, context)
            finally:
                end = time.monotonic()
                with lock:
                    coder_intervals.append({"invocation_id": request.invocation_id, "start_monotonic": start,
                                            "end_monotonic": end})

    # Keep the tested return-boundary diagnostic active through host close.
    # It delegates arguments/results/exceptions unchanged and saves only
    # bounded SDK locations, never exception messages or model payloads.
    import importlib.util
    observer_spec = importlib.util.spec_from_file_location('group_return_observer',
        Path(__file__).resolve().with_name('verify_agent_rework_route_native.py'))
    observer = importlib.util.module_from_spec(observer_spec)
    observer_spec.loader.exec_module(observer)
    app = agents.AgentApp(spec, state_dir=output / "groups-state", adapter=ObservedAdapter())
    facts['return_failure_directory'] = str(output)
    facts['dispatch_milestones_file'] = str(output / 'dispatch-milestones.json')
    with observe_settlement_initialization(output), observe_settlement_operations(output), observe_owned_completion_failures(output), observer.observe_return_failure(app.runtime.kernel, output), observe_dispatch_milestones(output), app:
        original_execute = app.coordination.execute
        def observe_controller(run_id, context):
            lease = context.lease
            verified = app.runtime.kernel.verify(lease)
            with lock:
                leases.append({"run_id": run_id, "execution_id": lease.execution_id, "lease_id": lease.lease_id,
                    "attempt": lease.attempt, "fence": lease.fence, "verified_execution_id": verified.execution_id,
                    "verified_attempt": verified.attempt, "verified_fence": verified.fence})
            return original_execute(run_id, context)
        app.coordination.execute = observe_controller
        original_tool = app.coordination.tool
        first_group_send = {}
        def observe(caller, name, arguments):
            event = {"caller": caller.row["invocation_id"], "action": name,
                "request_id": arguments.get("request_id"), "agent": arguments.get("agent"),
                "group_id": arguments.get("group_id")}
            if name == "agent_group_send":
                event["operation_start_monotonic"] = time.monotonic()
            try:
                result = original_tool(caller, name, arguments)
            except Exception as exc:
                if name == "agent_group_send":
                    event["operation_end_monotonic"] = time.monotonic()
                event.update(outcome="error", code=getattr(exc, "code", None), error_type=type(exc).__name__)
                with lock:
                    observed.append(event)
                raise
            if name == "agent_group_send":
                event["admission_return_monotonic"] = time.monotonic()
            event["outcome"] = "returned"
            if isinstance(result, dict):
                event["result"] = {key: result[key] for key in ("group_id", "invocation_id", "status") if key in result}
                if isinstance(result.get("members"), list) and all(type(item) is str for item in result["members"]):
                    event["result"]["members"] = result["members"]
            if name == "agent_group_send" and isinstance(result, dict):
                request_id = arguments.get("request_id")
                if request_id in ("a0", "a1"):
                    with lock:
                        first_group_send[request_id] = result.get("invocation_id")
                elif request_id in ("b0", "b1"):
                    with lock:
                        first_id = first_group_send.get("a" + request_id[1:])
                    observation = {"invocation_id": first_id, "inspection_start_monotonic": time.monotonic()}
                    if first_id is not None:
                        try:
                            first = app.store.get(first_id)
                            observation["agent_state"] = first["state"]
                            command = first.get("command")
                            if command is not None:
                                snap = app.runtime.kernel.get(command["execution_id"])
                                observation.update(execution_id=snap.execution_id, sdk_state=snap.state,
                                                   attempt=snap.attempt, fence=snap.fence)
                            else:
                                observation["sdk_state"] = "not_submitted"
                        except Exception as exc:
                            observation["inspection_error_type"] = type(exc).__name__
                    observation["inspection_end_monotonic"] = time.monotonic()
                    event["first_child_after_admission"] = observation
            with lock:
                observed.append(event)
            return result
        app.coordination.tool = observe
        facts["concurrency_probe_gate"] = {"placement": "before measured native adapter work",
            "release": "second coder adapter entry in the same round", "observations": gate_observations,
            "limitation": "Requires two handler entries before releasing the first; does not measure natural model tool-issuance timing or simultaneous model inference."}
        case_deadline = time.monotonic() + 3600
        root = app.planner(prompt, request_id="native-group-root")
        try:
            root.run.wait(max(.001, case_deadline - time.monotonic()))
            rows = app.store.run_rows(root.run.run_id)
            groups = app.store.groups_for_run(root.run.run_id)
            if len(groups) != 2:
                raise ValueError("expected two group manifests")
            g0 = next(group for group in groups if group["round"] == 0)
            g1 = next(group for group in groups if group["round"] == 1)
            # An independent root receives only this fixed opaque ID, never first-Run data.
            isolated_input = ("Use dispatcher tool agent_group_wait with group_id=" + g0["group_id"] +
                "; it must fail with agent_scope_denied. Then use artifact_publish with name=answer "
                "and value=ISOLATED_NATIVE. Reply DONE.")
            isolated = app.isolated(isolated_input, request_id="native-group-isolated")
            isolated.run.wait(max(.001, case_deadline - time.monotonic()))
            isolated_rows = app.store.run_rows(isolated.run.run_id)
            artifacts = {row["invocation_id"]: app.store.artifacts(row["invocation_id"]) for row in rows + isolated_rows}
            snapshots = {row["invocation_id"]: app.runtime.kernel.get(row["command"]["execution_id"]) for row in rows + isolated_rows}
            limits = {row["invocation_id"]: app.runtime.kernel.get_execution_limits(row["command"]["execution_id"]) for row in rows + isolated_rows}
            effects = {}
            valid_effects = True
            for row in rows + isolated_rows:
                if row["parent_invocation_id"] is None:
                    continue
                origin = row["content"]["origin"]
                effect = app.runtime.kernel.get_effect(origin["identity"]["effect_id"]).to_dict()
                identity = origin["identity"]
                parent = next(item for item in rows + isolated_rows if item["invocation_id"] == row["parent_invocation_id"])
                matches = (effect["name"] == "agent.call.admission" and effect["state"] == "committed"
                    and all(effect[key] == identity[key] for key in ("effect_id", "execution_id", "lease_id", "attempt", "fence"))
                    and effect["execution_id"] == parent["command"]["execution_id"] and effect["request"] == origin["request"]
                    and effect["response"] == {"invocation_id": row["invocation_id"]}
                    and (effect["attempt"], effect["fence"]) == (snapshots[parent["invocation_id"]].attempt, snapshots[parent["invocation_id"]].fence)
                    and all(effect[key] is None for key in ("recovery_id", "recovery_decision", "resolved_at", "indeterminate_at")))
                valid_effects = valid_effects and matches
                effects[row["invocation_id"]] = {**{key: effect[key] for key in ("effect_id", "execution_id", "lease_id", "attempt", "fence", "name", "state")},
                    "exact_request_and_response_match": bool(matches)}
            group_receipts = []
            for group in groups:
                app.coordination.groups._receipt(group["open_origin"], {"group_id": group["group_id"]})
                app.coordination.groups._receipt(group["close_origin"], {"group_id": group["group_id"], "members": group["members"]})
                for action in ("open", "close"):
                    effect = app.runtime.kernel.get_effect(group[action + "_origin"]["identity"]["effect_id"]).to_dict()
                    group_receipts.append({"group_id": group["group_id"], "action": action,
                        **{key: effect[key] for key in ("effect_id", "execution_id", "lease_id", "attempt", "fence", "name", "state")},
                        "ordinary_exact_receipt_verified": True})
            controllers = {run.run_id: app.store.controller(run.run_id)["command"]["execution_id"] for run in (root.run, isolated.run)}
            valid_limits = len(leases) == 2
            for row in rows + isolated_rows:
                lease = next((item for item in leases if item["run_id"] == row["run_id"]), None)
                limit = limits[row["invocation_id"]]
                valid_limits = valid_limits and lease is not None and limit is not None and (
                    lease["execution_id"] == controllers[row["run_id"]] == lease["verified_execution_id"]
                    and (lease["attempt"], lease["fence"]) == (lease["verified_attempt"], lease["verified_fence"])
                    and (limit["parent_execution_id"], limit["parent_attempt"], limit["parent_fence"]) ==
                        (lease["execution_id"], lease["attempt"], lease["fence"]))
            by_id = {row["invocation_id"]: row for row in rows}
            reviews = sorted((row for row in rows if row["agent"] == "reviewer"), key=lambda row: row["round"])
            coders = [row for row in rows if row["agent"] == "coder"]
            if len(reviews) != 2:
                raise ValueError("expected two reviewer invocations")
            review0, review1 = reviews
            group_checks = []
            for group, expected in ((g0, ["A_DRAFT", "B_DRAFT"]), (g1, ["A_FIXED", "B_FIXED"])):
                member_rows = [by_id[identity] for identity in group["members"]]
                group_checks.append(len(member_rows) == 2 and all(row["agent"] == "coder" and row["round"] == group["round"] for row in member_rows)
                    and [artifacts[row["invocation_id"]].get("answer") for row in member_rows] == expected)
            intervals_by_id = {item["invocation_id"]: item for item in coder_intervals}
            overlap_rounds = []
            for group in (g0, g1):
                intervals = [intervals_by_id.get(identity) for identity in group["members"]]
                if (len(intervals) == 2 and all(item is not None for item in intervals)
                        and max(item["start_monotonic"] for item in intervals) < min(item["end_monotonic"] for item in intervals)):
                    overlap_rounds.append(group["round"])
            concurrent_valid = len(coder_intervals) == 4 and len(intervals_by_id) == 4 and bool(overlap_rounds)
            bindings_valid = True
            for group, review in ((g0, review0), (g1, review1)):
                bindings = review["bindings"]
                artifact_bindings = [item for item in bindings if item.get("group_id") == group["group_id"] and item.get("member") == "artifacts.answer"]
                bindings_valid = bindings_valid and [item["invocation_id"] for item in artifact_bindings] == group["members"] and all(
                    item.get("version") == 1 and item.get("run_id") == root.run.run_id and item.get("problem_id") == group["problem_id"]
                    and item.get("round") == group["round"] and item.get("path") == ["group", "members", index, "artifacts", "answer"]
                    for index, item in enumerate(artifact_bindings))
                bindings_valid = bindings_valid and review["input"]["group"]["group_id"] == group["group_id"]
            feedback = review1["input"].get("review_feedback", {})
            feedback_bindings = [item for item in review1["bindings"] if item.get("invocation_id") == review0["invocation_id"]]
            feedback_valid = (feedback.get("invocation_id") == review0["invocation_id"] and feedback.get("artifacts", {}).get("answer") == "NEEDS_FIX"
                and review1["input"].get("logical_reviewer_id") == review0["invocation_id"]
                and any(item.get("member") == "artifacts.answer" and item.get("version") == 1
                    and item.get("path") == ["review_feedback", "artifacts", "answer"] for item in feedback_bindings)
                and all(row["input"].get("review_feedback", {}).get("invocation_id") == review0["invocation_id"]
                    and row["input"]["review_feedback"]["artifacts"].get("answer") == "NEEDS_FIX"
                    and row["input"].get("logical_reviewer_id") == review0["invocation_id"]
                    and any(item.get("invocation_id") == review0["invocation_id"] and item.get("member") == "artifacts.answer"
                        and item.get("version") == 1 and item.get("path") == ["review_feedback", "artifacts", "answer"]
                        for item in row["bindings"]) for row in coders if row["round"] == 1))
            neg = {item.get("code") for item in observed if item["outcome"] == "error"}
            def returned(request):
                return [item.get("result", {}) for item in observed if item["request_id"] == request and item["outcome"] == "returned"]
            replay_valid = (len(returned("close0")) == 2 and returned("close0")[0] == returned("close0")[1]
                and len(returned("rework0")) == 2 and returned("rework0")[0] == returned("rework0")[1]
                and returned("rework0")[0].get("group_id") == g1["group_id"])
            negative_checks = {
                "unclosed": any(item["caller"] == root.invocation_id and item["action"] == "agent_group_wait"
                    and item["group_id"] == g0["group_id"] and item.get("code") == "agent_group_not_closed" for item in observed),
                "late": any(item["caller"] == root.invocation_id and item["request_id"] == "late0"
                    and item.get("code") == "agent_group_closed" for item in observed),
                "rework_conflict": any(item["caller"] == root.invocation_id and item["request_id"] == "rework-conflict"
                    and item.get("code") == "agent_rework_conflict" for item in observed),
                "wrong_reviewer": any(item["caller"] == root.invocation_id and item["request_id"] == "wrong-reviewer"
                    and item.get("code") == "agent_rework_reviewer_mismatch" for item in observed),
                "foreign_group": any(item["caller"] == isolated.invocation_id and item["action"] == "agent_group_wait"
                    and item["group_id"] == g0["group_id"] and item.get("code") == "agent_scope_denied" for item in observed),
            }
            from dispatcher_sdk.agents.bindings import BindingError, resolve_bindings
            ambiguity = None
            try:
                resolve_bindings({"inputs": {"x": {"ref": "coder.artifacts.answer"}}, "dependencies": []}, rows,
                    run_id=root.run.run_id, problem_id=root.snapshot["problem_id"], round=0)
            except BindingError as exc:
                ambiguity = exc.code
            expected_observed0 = {"values": ["A_DRAFT", "B_DRAFT"], "prior": "NONE", "logical_reviewer_id": "NONE"}
            expected_observed1 = {"values": ["A_FIXED", "B_FIXED"], "prior": "NEEDS_FIX", "logical_reviewer_id": review0["invocation_id"]}
            cleanup = group_native_cleanup_evidence(app, rows + isolated_rows)
            good = (cleanup["all_valid"] and len(rows) == 7 and len(isolated_rows) == 1 and root.run.run_id != isolated.run.run_id
                and len(coders) == 4 and all(item["state"] == "succeeded" for item in rows + isolated_rows)
                and all(item["run_id"] == root.run.run_id and item["problem_id"] == root.snapshot["problem_id"] for item in rows)
                and all(item["deadline"] <= root.snapshot["deadline"] for item in rows)
                and all(item["parent_invocation_id"] == root.invocation_id for item in rows if item["invocation_id"] != root.invocation_id)
                and all(snapshots[item["invocation_id"]].state == "succeeded" and item["session_id"] for item in rows + isolated_rows)
                and len({item["session_id"] for item in rows + isolated_rows}) == 8
                and all(group_checks) and concurrent_valid and bindings_valid and feedback_valid and replay_valid and valid_effects and valid_limits
                and g1["lineage"] == {"source_group_id": g0["group_id"], "review_invocation_id": review0["invocation_id"], "logical_reviewer_id": review0["invocation_id"]}
                and artifacts[review0["invocation_id"]] == {"answer": "NEEDS_FIX", "observed": expected_observed0}
                and artifacts[review1["invocation_id"]] == {"answer": "ACCEPTED_NATIVE", "observed": expected_observed1}
                and artifacts[root.invocation_id] == {"answer": "ACCEPTED_NATIVE"}
                and artifacts[isolated.invocation_id] == {"answer": "ISOLATED_NATIVE"}
                and all(negative_checks.values())
                and ambiguity == "ambiguous" and root.run.usage["agent_calls"]["spent"] == 7
                and 7 <= root.run.usage["model_turns"]["spent"] <= 128
                and root.run.snapshot["state"] == isolated.run.snapshot["state"] == "succeeded")
            facts.update(rows=[{**{key: row[key] for key in ("invocation_id", "agent", "parent_invocation_id", "run_id", "problem_id", "round", "state", "session_id", "deadline", "bindings")},
                                "execution_id": row["command"]["execution_id"]} for row in rows + isolated_rows],
                native_cleanup=cleanup, groups=groups, artifacts=artifacts, observations=observed, controller_leases=leases,
                coder_adapter_intervals=coder_intervals, overlapping_coder_rounds=overlap_rounds,
                concurrency_note="Intervals span the unchanged real adapter execute call, including startup; overlap alone does not prove simultaneous model inference. Group-send times bracket the coordination tool call; first-child state is sampled just after the second admission returns, not atomically with it.",
                execution_limits=limits, admission_effects=effects, group_receipts=group_receipts,
                reviewer_inputs=[row["input"] for row in reviews],
                rework_coder_inputs=[row["input"] for row in coders if row["round"] == 1],
                usage=root.run.usage, isolated_usage=isolated.run.usage,
                sdk_run_ids=[root.run.run_id, isolated.run.run_id], ambiguity_unit_check=ambiguity,
                reviewer_session_note="Reviewer rounds are distinct invocations and sessions; logical identity is preserved by lineage.",
                checks={"group_artifacts": group_checks, "coder_adapter_overlap": bool(concurrent_valid), "bindings": bool(bindings_valid), "feedback": bool(feedback_valid),
                        "replay": bool(replay_valid), "effects": bool(valid_effects), "limits": bool(valid_limits),
                        "negatives": negative_checks, "negative_codes": sorted(neg)})
            return ("passed" if good else "failed"), facts
        except Exception as exc:
            facts.update(exception_type=type(exc).__name__, exception_locations=exception_locations(exc),
                         observations=observed, controller_leases=leases,
                         coder_adapter_intervals=coder_intervals,
                         diagnostics=root.snapshot.get("diagnostics", []))
            try:
                partial = app.store.run_rows(root.run.run_id)
                facts["partial_rows"] = [{**{key: row[key] for key in ("invocation_id", "agent", "run_id", "round", "state", "session_id")},
                    "diagnostics": app.store.diagnostics(row["invocation_id"])} for row in partial]
                facts["partial_groups"] = app.store.groups_for_run(root.run.run_id)
            except Exception as inspection_error:
                facts["partial_inspection_exception_type"] = type(inspection_error).__name__
            return "failed", facts


def native_calls(output, executable, model=None, provider_resources=None):
    """Exercise G07 through real OpenCode and host-bound SDK tools.

    The observer records coordination calls but delegates every operation to
    the unchanged SDK. It records only the fixed test inputs and receipt IDs.
    """
    agents, adapter, model, facts = native_environment(executable, model, provider_resources)
    spec = agents.ApplicationSpec({
        "planner": {"trigger": {"mode": "call"},
                    "output": {"required": ["answer"], "declared": {"answer": "text"}}},
        "worker": {"trigger": {"mode": "call"},
                   "access": {"invoke": ["planner"], "send": ["planner"], "read_artifacts": ["planner"]},
                   "output": {"required": ["answer"], "declared": {"answer": "text"}}},
        "closed": {"trigger": {"mode": "call"}},
    }, defaults={"runtime": {"model": model}, "budget": {"seconds": 360, "agent_calls": 8, "model_turns": 64}})
    facts["configuration"] = spec.to_dict()
    leases, observed, lock = [], [], threading.Lock()
    prompt = (
        "Use only dispatcher SDK tools. First call agent_context with {} and take your own invocation_id. "
        "Call agent_wait with that same invocation_id; it must fail with agent_wait_cycle. "
        "Call agent_call with agent=closed, input=DENIED_NATIVE, request_id=denied-native; it must fail with agent_permission_denied. "
        "Call agent_call with agent=worker, input=CALL_NATIVE, request_id=call-native and wait for its result. "
        "Call agent_call again with exactly the same three arguments and confirm the same invocation_id is returned. "
        "Then call agent_send with agent=worker, input=SEND_NATIVE, request_id=send-native. "
        "Call agent_wait on the invocation_id returned by agent_send and read its answer artifact. "
        "After both worker answer artifacts are returned, join their exact values with | and call artifact_publish "
        "with name=answer and the joined value. Reply DONE only after all steps."
    )
    worker_prompt = output / "g07-worker-prompt.txt"
    worker_prompt.write_text("The INPUT section contains a JSON-encoded string. Decode that JSON string first; "
        "its surrounding JSON quotation marks are not part of the marker. If the decoded marker is CALL_NATIVE, "
        "use dispatcher artifact_publish with name=answer and string value CALL_NATIVE. If it is SEND_NATIVE, "
        "publish string value SEND_NATIVE. Do not add quotation marks to either artifact value. "
        "Reply DONE after the tool succeeds.", encoding="utf-8")
    # Freeze the worker task instructions at admission; the prompt is local and synthetic.
    definitions = spec.to_dict()
    definitions["agents"]["worker"]["prompt"] = str(worker_prompt)
    spec = agents.ApplicationSpec(definitions["agents"], defaults=definitions["defaults"])
    facts["configuration"] = spec.to_dict()
    with agents.AgentApp(spec, state_dir=output / "calls-state", adapter=adapter) as app:
        original_execute = app.coordination.execute
        def observe_controller(run_id, context):
            lease = context.lease
            verified = app.runtime.kernel.verify(lease)
            with lock:
                leases.append({"execution_id": lease.execution_id, "lease_id": lease.lease_id,
                    "attempt": lease.attempt, "fence": lease.fence,
                    "verified_execution_id": verified.execution_id,
                    "verified_attempt": verified.attempt, "verified_fence": verified.fence})
            return original_execute(run_id, context)
        app.coordination.execute = observe_controller
        original_tool = app.coordination.tool
        def observe(caller, name, arguments):
            fixed = (name, arguments.get("agent"), arguments.get("input"), arguments.get("request_id"))
            label = next((label for expected, label in (
                (("agent_call", "worker", "CALL_NATIVE", "call-native"), "call"),
                (("agent_send", "worker", "SEND_NATIVE", "send-native"), "send"),
                (("agent_call", "closed", "DENIED_NATIVE", "denied-native"), "denied")) if fixed == expected), None)
            if name == "agent_wait":
                label = "self_wait" if arguments.get("invocation_id") == caller.row["invocation_id"] else "wait"
            try:
                result = original_tool(caller, name, arguments)
            except Exception as exc:
                if label:
                    from dispatcher_sdk.agents.tools import ToolCallError
                    with lock:
                        observed.append({"action": label, "outcome": "error",
                            "caller_invocation_id": caller.row["invocation_id"],
                            "code": exc.code if isinstance(exc, ToolCallError) else None})
                raise
            if label:
                with lock:
                    observed.append({"action": label, "outcome": "returned",
                        "caller_invocation_id": caller.row["invocation_id"],
                        "invocation_id": result.get("invocation_id") if isinstance(result, dict) else None})
            return result
        app.coordination.tool = observe
        root = app.planner(prompt, request_id="native-calls")
        try:
            root.wait(365)
            root.run.wait(15)
            rows = app.store.run_rows(root.run.run_id)
            controller = app.store.controller(root.run.run_id)
            controller_id = controller["command"]["execution_id"]
            controller_snapshot = app.runtime.kernel.get(controller_id)
            root_row = next(row for row in rows if row["invocation_id"] == root.invocation_id)
            children = [row for row in rows if row["parent_invocation_id"] is not None]
            artifacts = {row["invocation_id"]: app.store.artifacts(row["invocation_id"]) for row in rows}
            limits = {row["invocation_id"]: app.runtime.kernel.get_execution_limits(row["command"]["execution_id"])
                      for row in rows}
            effects = {}
            for child in children:
                origin = child["content"]["origin"]
                effects[child["invocation_id"]] = app.runtime.kernel.get_effect(origin["identity"]["effect_id"]).to_dict()
            snapshots = [app.runtime.kernel.get(row["command"]["execution_id"]) for row in rows]
            row_facts = [{"invocation_id": row["invocation_id"], "agent": row["agent"],
                "parent_invocation_id": row["parent_invocation_id"], "run_id": row["run_id"],
                "state": row["state"], "session_id": row["session_id"],
                "execution_id": row["command"]["execution_id"], "input": row["input"] if row["agent"] == "worker" else "PLANNER_PROMPT"}
                for row in rows]
            diagnostics = root.snapshot["diagnostics"]
            root_observed = [event for event in observed
                             if event["caller_invocation_id"] == root.invocation_id]
            calls = [event for event in root_observed if event["action"] == "call" and event["outcome"] == "returned"]
            sends = [event for event in root_observed if event["action"] == "send" and event["outcome"] == "returned"]
            worker_by_input = {row["input"]: row for row in children}
            valid_lease = (len(leases) == 1
                and leases[0]["execution_id"] == controller_id
                and (leases[0]["verified_execution_id"], leases[0]["verified_attempt"], leases[0]["verified_fence"]) ==
                    (controller_id, leases[0]["attempt"], leases[0]["fence"])
                and (controller_snapshot.attempt, controller_snapshot.fence) == (leases[0]["attempt"], leases[0]["fence"]))
            valid_limits = valid_lease and all(limit is not None and
                (limit["parent_execution_id"], limit["parent_attempt"], limit["parent_fence"]) ==
                (controller_id, leases[0]["attempt"], leases[0]["fence"]) for limit in limits.values())
            valid_effects = len(children) == 2
            for child in children:
                origin = child["content"]["origin"]
                identity, effect = origin["identity"], effects[child["invocation_id"]]
                valid_effects = valid_effects and (effect["name"] == "agent.call.admission" and effect["state"] == "committed"
                    and all(effect[key] == identity[key] for key in ("effect_id", "execution_id", "lease_id", "attempt", "fence"))
                    and effect["execution_id"] == root_row["command"]["execution_id"]
                    and effect["request"] == origin["request"] and effect["response"] == {"invocation_id": child["invocation_id"]}
                    and all(effect[key] is None for key in ("recovery_id", "recovery_decision", "resolved_at", "indeterminate_at")))
            codes = {item.get("code") for item in diagnostics if item.get("phase") == "tool"}
            exact_failures = {(item["action"], item.get("code")) for item in root_observed
                              if item["outcome"] == "error"}
            expected_inputs = {"CALL_NATIVE", "SEND_NATIVE"}
            good = (len(rows) == 3 and len(children) == 2 and set(worker_by_input) == expected_inputs
                and all(row["run_id"] == root.run.run_id and row["state"] == "succeeded" for row in rows)
                and all(row["parent_invocation_id"] == root.invocation_id for row in children)
                and len({row["session_id"] for row in rows}) == 3 and all(row["session_id"] for row in rows)
                and all(snapshot.state == "succeeded" for snapshot in snapshots)
                and controller_snapshot.state == "succeeded" and valid_limits and valid_effects
                and len(calls) == 2 and calls[0]["invocation_id"] == calls[1]["invocation_id"] == worker_by_input["CALL_NATIVE"]["invocation_id"]
                and len(sends) == 1 and sends[0]["invocation_id"] == worker_by_input["SEND_NATIVE"]["invocation_id"]
                and any(item["action"] == "wait" and item.get("invocation_id") == sends[0]["invocation_id"] for item in root_observed)
                and {"agent_wait_cycle", "agent_permission_denied"} <= codes
                and {("self_wait", "agent_wait_cycle"),
                     ("denied", "agent_permission_denied")} <= exact_failures
                and artifacts[root.invocation_id] == {"answer": "CALL_NATIVE|SEND_NATIVE"}
                and all(artifacts[row["invocation_id"]] == {"answer": row["input"]} for row in children)
                and root.run.usage["agent_calls"]["spent"] == 3 and root.run.usage["model_turns"]["spent"] > 0)
            facts.update(rows=row_facts, artifacts=artifacts, observations=observed, diagnostics=diagnostics,
                controller={"execution_id": controller_id, "state": controller_snapshot.state, "live_leases": leases},
                execution_limits=limits, admission_effects=effects, usage=root.run.usage,
                sdk_run_state=root.run.snapshot["state"], controller_limits_match=bool(valid_limits),
                limits_lease_id_note="Kernel execution limits expose parent execution, attempt and fence, not parent lease ID",
                admission_effects_match=bool(valid_effects))
            good = good and facts["sdk_run_state"] == "succeeded"
            return ("passed" if good else "failed"), facts
        except Exception as exc:
            facts.update(exception_type=type(exc).__name__, observations=observed,
                         diagnostics=root.snapshot["diagnostics"], live_leases=leases)
            return "failed", facts


def isolation_contract(output):
    import dispatcher_sdk.agents as agents
    from dispatcher_sdk.agents.opencode import OpenCodeAdapter
    facts = {"module": agents.__file__, "version": importlib.metadata.version("dispatcher-sdk"),
             "interpreter": sys.executable, "native_strict_backend_provided": False,
             "real_strict_isolation_accepted": False}
    if Path(agents.__file__).resolve().is_relative_to(Path(__file__).resolve().parents[1]):
        return "failed", {**facts, "reason": "use an installed wheel outside checkout"}
    caps = agents.RuntimeCapabilities.from_mapping(OpenCodeAdapter().capabilities()["isolation"])
    grant = agents.negotiate_isolation(agents.IsolationRequirement("tools"), caps)
    facts["tools_grant"] = {"mode": grant.mode, "guarantee": grant.guarantee}
    launches = []
    class ObservedOpenCode(OpenCodeAdapter):
        def execute(self, request, context):
            launches.append(request.invocation_id)
            return super().execute(request, context)
    spec = agents.ApplicationSpec({"worker": {"runtime": {"model": "example/model"}, "files": {"mode": "strict"}}})
    with agents.AgentApp(spec, state_dir=output / "isolation-state", adapter=ObservedOpenCode()) as app:
        try:
            app.worker("Synthetic instruction that must never execute", request_id="strict-refusal")
        except agents.CapabilityError as exc:
            facts["refusal_code"] = exc.code
        facts["request_admitted"] = app.store.by_request("strict-refusal") is not None
    invalid = []
    for label, report in {
        "missing": {}, "unknown_version": {"schema_version": 2, "sdk_file_tools": True},
        "synthetic_strict": {"schema_version": 1, "sdk_file_tools": True, "strict": True},
    }.items():
        try:
            agents.RuntimeCapabilities.from_mapping(report)
        except agents.CapabilityError:
            invalid.append(label)
    facts.update(rejected=invalid, runtime_launches=launches)
    valid = (facts.get("refusal_code") == "strict_backend_unavailable" and not launches
             and not facts["request_admitted"] and len(invalid) == 3 and grant.guarantee == "sdk_file_tools_only")
    return ("passed" if valid else "failed"), facts


def native_goal(output, executable, model=None, provider_resources=None):
    agents, adapter, model, facts = native_environment(executable, model, provider_resources)
    from dispatcher_sdk.agents.application import AgentExecutionError
    import importlib.util
    helper_spec = importlib.util.spec_from_file_location('goal_mailbox_evidence',
        Path(__file__).resolve().with_name('verify_agent_mailbox_native.py'))
    mailbox = importlib.util.module_from_spec(helper_spec)
    helper_spec.loader.exec_module(mailbox)
    requests, validations = [], []
    class ObservedAdapter:
        @property
        def host_tools_revision(self):
            return adapter.host_tools_revision
        def capabilities(self):
            return adapter.capabilities()
        def validate_configuration(self, config):
            return adapter.validate_configuration(config)
        def execute(self, request, context):
            requests.append({"agent": request.agent, "invocation_id": request.invocation_id,
                "session_id": request.session_id, "deadline": request.deadline,
                "workspace": str(request.workspace), "state_dir": str(request.state_dir),
                "tool_endpoint": context.tool_endpoint,
                **{k: getattr(context.kernel_context.lease, k) for k in ('execution_id', 'lease_id', 'attempt', 'fence')}})
            return adapter.execute(request, context)
    def validate(context):
        validations.append({"agent": context.role, "invocation_id": context.instance,
            "session_id": context.session, "run_id": context.run, "artifacts": context.artifacts})
        if context.artifacts == {"answer": "DRAFT_NATIVE"}:
            return agents.ValidationResult("continue", {
                "instruction": "Use the SDK artifact_publish tool with name=answer value=GOAL_NATIVE_FIXED. Reply DONE after it succeeds."})
        if context.artifacts == {"answer": "GOAL_NATIVE_FIXED"}:
            return agents.ValidationResult("passed")
        return agents.ValidationResult("blocked", "unexpected synthetic artifact")
    def blocked(_):
        return agents.ValidationResult("blocked", "synthetic external input is required")
    def error(_):
        raise RuntimeError("private validator detail must not reach result")
    spec = agents.ApplicationSpec({
        "writer": {"completion": {"mode": "goal", "validator": "check"}},
        "blocked": {"completion": {"mode": "goal", "validator": "blocked"}},
        "error": {"completion": {"mode": "goal", "validator": "error"}},
        "downstream": {"inputs": {"value": {"ref": "blocked.artifacts.answer"}}},
    }, defaults={"runtime": {"model": model}, "budget": {"seconds": 240, "model_turns": 32},
                 "output": {"required": ["answer"], "declared": {"answer": "text"}}})
    facts["configuration"] = spec.to_dict()
    with agents.AgentApp(spec, state_dir=output / "goal-state", adapter=ObservedAdapter(),
                         validators={"check": validate, "blocked": blocked, "error": error}) as app:
        invocation = app.writer("Use SDK artifact_publish name=answer value=DRAFT_NATIVE. Reply DONE. Follow any later host validator feedback in this same conversation.",
                                request_id="native-goal")
        try:
            invocation.wait(245)
            invocation.run.wait(10)
            history = invocation.artifact_history("answer")
            negative = {}
            for role, expected in (("blocked", "goal_blocked"), ("error", "validator_execution_failed")):
                item = app.agent(role)("Use SDK artifact_publish name=answer value=NEGATIVE_NATIVE. Reply DONE.",
                                       request_id="native-goal-" + role)
                original_row = app.store.get(item.invocation_id)
                original = {key: original_row[key] for key in ('invocation_id', 'run_id', 'created', 'deadline')}
                original_budget = original_row['config']['budget']
                raised = False
                try:
                    item.run.wait(180)
                except AgentExecutionError:
                    raised = True
                snapshot = item.snapshot
                evidence = mailbox.snapshot(app, item)
                while evidence['finish_receipt'] is None and time.time() < evidence['deadline']:
                    time.sleep(.05)
                    evidence = mailbox.snapshot(app, item)
                before_count = len(requests)
                replay = app.agent(role)("Use SDK artifact_publish name=answer value=NEGATIVE_NATIVE. Reply DONE.",
                                         request_id="native-goal-" + role)
                replay_evidence = mailbox.snapshot(app, replay)
                role_entries = [entry for entry in requests if entry['invocation_id'] == item.invocation_id]
                effect = evidence['effect'] or {}
                finish = evidence['finish_receipt'] or {}
                exact = (len(role_entries) == 1 and all(role_entries[0][k] == effect.get(k)
                            for k in ('execution_id', 'lease_id', 'attempt', 'fence'))
                    and role_entries[0]['deadline'] == evidence['deadline']
                    and all(evidence[k] == v for k, v in original.items())
                    and evidence['frozen_budget'] == original_budget
                    and mailbox.cleanup_exact(evidence) and effect.get('state') == 'committed'
                    and effect.get('name') == 'agent.runtime'
                    and effect.get('request') == {'invocation_id': item.invocation_id}
                    and all(effect.get(k) is None for k in ('recovery_id', 'recovery_decision', 'resolved_at', 'indeterminate_at'))
                    and evidence['execution']['state'] == 'succeeded'
                    and finish.get('state') == 'failed' and finish.get('run_id') == evidence['run_id']
                    and finish.get('command_id') == 'finish:' + item.invocation_id
                    and evidence['usage']['agent_calls']['spent'] == 1
                    and evidence['usage']['model_turns']['spent'] > 0
                    and replay.invocation_id == item.invocation_id and evidence == replay_evidence
                    and replay.snapshot['result'] == snapshot['result']
                    and len(requests) == before_count)
                negative[role] = {"raised": raised, "snapshot": snapshot,
                    "expected": expected, "run": item.run.snapshot, "exact_evidence": exact,
                    "evidence": evidence, "invocations": [node.snapshot for node in item.run.invocations],
                    "usage": item.run.usage}
            writer_requests = [row for row in requests if row["agent"] == "writer"]
            writer_evidence = mailbox.snapshot(app, invocation)
            writer_effect = writer_evidence['effect'] or {}
            writer_ops = writer_evidence['native_operations']
            writer_cleanup_exact = (len(writer_ops) == len(writer_requests) == 2
                and len({op.get('operation_id') for op in writer_ops}) == 2
                and writer_evidence['execution'] is not None
                and writer_evidence['execution']['state'] == 'succeeded'
                and writer_effect.get('state') == 'committed'
                and writer_effect.get('name') == 'agent.runtime'
                and writer_effect.get('request') == {'invocation_id': invocation.invocation_id}
                and all(all(op.get(k) == writer_effect.get(k)
                            for k in ('execution_id', 'lease_id', 'attempt', 'fence')) for op in writer_ops)
                and all(any(op.get('state') == 'cleaned'
                    and (op.get('receipt') or {}).get('tree_cleanup') == 'confirmed'
                    and (op.get('receipt') or {}).get('operation_id') == op.get('operation_id')
                    and all(op.get(k) == entry[k] == (op.get('receipt') or {}).get(k)
                            for k in ('invocation_id', 'deadline', 'execution_id', 'lease_id', 'attempt', 'fence'))
                    and op.get('effect_id') == writer_effect.get('effect_id')
                        == (op.get('receipt') or {}).get('effect_id')
                    for entry in writer_requests) for op in writer_ops))
            facts.update(requests=requests, validations=validations, snapshot=invocation.snapshot,
                         history=history, usage=invocation.run.usage, sdk_run=invocation.run.snapshot, negative=negative,
                         writer_evidence=writer_evidence, writer_cleanup_exact=writer_cleanup_exact)
            second_session = writer_requests[1]["session_id"] if len(writer_requests) == 2 else None
            valid = (writer_cleanup_exact and len(writer_requests) == 2 and second_session is not None
                and len(validations) == 2 and validations[0]["session_id"] == validations[1]["session_id"] == second_session
                and len({row["invocation_id"] for row in writer_requests}) == 1
                and len({row["deadline"] for row in writer_requests}) == 1
                and len({row["state_dir"] for row in writer_requests}) == 1
                and len({row["tool_endpoint"] for row in writer_requests}) == 2
                and history == [{"version": 1, "step": 0, "value": "DRAFT_NATIVE"},
                                {"version": 2, "step": 1, "value": "GOAL_NATIVE_FIXED"}]
                and invocation.run.usage["agent_calls"]["spent"] == 1
                and invocation.run.usage["model_turns"]["spent"] >= 2
                and all(row["raised"] and row["exact_evidence"] and row["snapshot"]["state"] == "failed"
                    and row["snapshot"]["result"]["value"]["failure"]["code"] == row["expected"]
                    and row["run"]["state"] == "failed" for row in negative.values())
                and "downstream" not in {row["agent"] for row in requests}
                and "private validator detail" not in json.dumps(negative))
            return ("passed" if valid else "failed"), facts
        except Exception as exc:
            facts.update(exception_type=type(exc).__name__, requests=requests, validations=validations,
                         snapshot=invocation.snapshot, history=invocation.artifact_history("answer"))
            return "failed", facts


def native_service(output, executable, model=None, provider_resources=None):
    """Observe real service execution; do not manufacture mailbox occupancy."""
    agents, adapter, model, facts = native_environment(executable, model, provider_resources)
    scenario_deadline = time.monotonic() + 2400
    def remaining(limit):
        seconds = min(limit, scenario_deadline - time.monotonic())
        if seconds <= 0:
            raise TimeoutError("service scenario deadline exceeded")
        return seconds
    observations, lock, entered = {}, threading.Lock(), threading.Event()
    @contextmanager
    def observe_execution():
        # Observe the actual SDK method without replacing the adapter's execution
        # authority. Only fixed synthetic paths/session IDs are retained.
        if sys.getprofile() is not None or threading.getprofile() is not None:
            raise RuntimeError("service observer requires an unused profiling slot")
        code = type(adapter).execute.__code__
        def observe(frame, event, value):
            if frame.f_code is not code or frame.f_locals.get("self") is not adapter:
                return
            request = frame.f_locals["request"]
            with lock:
                if event == "call":
                    observations[request.invocation_id] = {
                        "session_on_entry": request.session_id,
                        "workspace": str(request.workspace), "state_dir": str(request.state_dir),
                        "entered_at": timestamp(), "monotonic": time.monotonic()}
                    entered.set()
                elif event == "return" and value is not None:
                    observations[request.invocation_id]["finished_at"] = timestamp()
                    observations[request.invocation_id]["finished_monotonic"] = time.monotonic()
        sys.setprofile(observe)
        threading.setprofile(observe)
        try:
            yield
        finally:
            threading.setprofile(None)
            sys.setprofile(None)

    spec = agents.ApplicationSpec({"worker": {
        "lifetime": "service", "trigger": {"mode": "message"},
        "mailbox": {"policy": "queue", "capacity": 1},
        "files": {"read": ["session.txt"], "write": ["session.txt"]},
    }}, defaults={"runtime": {"model": model}, "budget": {"seconds": 600, "agent_calls": 8, "model_turns": 12}})
    missing = []
    checks = {}
    facts.update(checks=checks, missing_checks=missing, observations=observations)
    with observe_execution(), agents.AgentApp(spec, state_dir=output / "service-state", adapter=adapter) as app:
        first = app.worker('Use file_write to write session.txt containing exactly ALPHA. Reply exactly FIRST.',
                           request_id="service-first", session_key="A")
        if not entered.wait(remaining(90)):
            missing.extend(["first native execution started", "concurrent same-key FIFO", "independent key isolation"])
            return "not_run", facts
        def submit_second():
            return app.worker('Use file_read on session.txt. Reply exactly SECOND- followed by the file contents.',
                              request_id="service-second", session_key="A")
        def submit_other():
            return app.worker('Use file_write to write session.txt containing exactly BETA. Reply exactly OTHER.',
                              request_id="service-other", session_key="B")
        with ThreadPoolExecutor(max_workers=2) as pool:
            future_second, future_other = pool.submit(submit_second), pool.submit(submit_other)
            second, other = future_second.result(timeout=remaining(60)), future_other.result(timeout=remaining(60))
        queued = second.snapshot
        try:
            app.worker("overflow", request_id="service-overflow", session_key="A")
            checks["queue_full_rejected"] = False
        except agents.ServiceError:
            checks["queue_full_rejected"] = queued["service"]["state"] == "queued"
        invocations = [first, second, other]
        facts["runs"] = [{"invocation_id": item.invocation_id, "run_id": item.run.run_id,
                          "initial": item.snapshot} for item in invocations]
        for item, row in zip(invocations, facts["runs"]):
            try:
                row["output"] = item.run.wait(remaining(610))
            except Exception as exc:
                row["exception_type"] = type(exc).__name__
            row["final"], row["usage"] = item.snapshot, item.run.usage
        a, b, c = facts["runs"]
        checks["exact_outputs"] = [row.get("output") for row in facts["runs"]] == ["FIRST", "SECOND-ALPHA", "OTHER"]
        checks["separate_runs"] = len({row["run_id"] for row in facts["runs"]}) == 3
        checks["separate_budgets"] = all(row["usage"]["agent_calls"]["spent"] >= 1 and
            row["usage"]["model_turns"]["spent"] >= 1 and row["final"]["deadline"] > row["final"]["created"]
            for row in facts["runs"])
        oa, ob, oc = (observations.get(item.invocation_id, {}) for item in invocations)
        checks["fifo"] = bool(oa.get("finished_monotonic") and ob.get("monotonic") and
                              oa["finished_monotonic"] <= ob["monotonic"] and queued["service"]["state"] == "queued")
        checks["native_session_resume"] = bool(a["final"]["session_id"] and c["final"]["session_id"] and
            a["final"]["session_id"] == b["final"]["session_id"] == ob.get("session_on_entry") and
            c["final"]["session_id"] != a["final"]["session_id"])
        checks["private_workspace"] = bool(oa.get("workspace") and oa.get("workspace") == ob.get("workspace")
                                            and oa.get("workspace") != oc.get("workspace"))
        checks["independent_key_overlap"] = bool(oa.get("monotonic") and oa.get("finished_monotonic") and
                                                  oc.get("monotonic") and oa["monotonic"] <= oc["monotonic"] < oa["finished_monotonic"])
    # No harness gate delays the real model. If it settles before a competing
    # submission, record that the required occupancy was not observed.
    facts["policies"] = {}
    for policy in ("reject", "replace_pending", "cancel_and_replace"):
        entered.clear()
        policy_spec = agents.ApplicationSpec({"worker": {"lifetime": "service", "trigger": {"mode": "message"},
            "mailbox": {"policy": policy, "capacity": 1}}}, defaults={"runtime": {"model": model},
            "budget": {"seconds": 600, "agent_calls": 8, "model_turns": 12}})
        record = facts["policies"][policy] = {}
        with observe_execution(), agents.AgentApp(policy_spec, state_dir=output / ("service-policy-" + policy), adapter=adapter) as app:
            active = app.worker("Consider this request carefully and then reply exactly ACTIVE.",
                                request_id="active", session_key="A")
            if not entered.wait(remaining(90)):
                missing.append(policy + ": native owner did not start")
                continue
            record["active_before"] = active.snapshot
            if record["active_before"]["state"] in {"succeeded", "failed", "cancelled", "recovery_required"}:
                missing.append(policy + ": owner finished before competing submission")
                continue
            if policy == "reject":
                try:
                    app.worker("rejected", request_id="rejected", session_key="A")
                    checks["reject_busy"] = False
                except agents.ServiceError:
                    checks["reject_busy"] = True
            elif policy == "replace_pending":
                old = app.worker("Reply exactly OLD.", request_id="old", session_key="A")
                old_before = old.snapshot
                fresh = app.worker("Reply exactly FRESH.", request_id="fresh", session_key="A")
                record.update(old_before=old_before, old_after=old.snapshot, replacement=fresh.snapshot)
                if old_before["service"]["state"] != "queued":
                    missing.append("replace_pending: prior message was not observed queued")
                else:
                    checks["replace_pending"] = (record["old_after"]["state"] == "cancelled" and
                        old.invocation_id not in observations and record["replacement"]["service"]["state"] == "queued")
                try:
                    record["replacement_output"] = fresh.run.wait(remaining(610))
                    checks["replace_output"] = record["replacement_output"] == "FRESH"
                except Exception as exc:
                    record["replacement_exception"] = type(exc).__name__
                    checks["replace_output"] = False
            else:
                fresh = app.worker("Reply with the single token REPLACEMENT, with no punctuation or other text.", request_id="fresh", session_key="A")
                record.update(active_after=active.snapshot, replacement=fresh.snapshot)
                checks["cancel_requested"] = bool(record["active_after"]["cancel_requested"])
                # Unknown cancellation is not cleanup. A queued successor must
                # retain its exact owner or quarantine until the SDK settles it.
                replacement = record["replacement"]["service"]
                active_state = record["active_after"]["state"]
                if active_state not in {"succeeded", "failed", "cancelled", "recovery_required"}:
                    checks["no_false_cleanup"] = (replacement["state"] == "queued" and
                        (replacement["owner"] == active.invocation_id or replacement["quarantined"]))
                elif active_state == "cancelled":
                    # Fast, proven cancellation need not leave a live-owner
                    # observation window. Require the actual settlement proof.
                    original_row = app.store.get(active.invocation_id)
                    execution = app.runtime.kernel.get(original_row["command"]["execution_id"])
                    effect = app.runtime.kernel.get_effect("runtime:" + active.invocation_id)
                    operations = app.native_ownership.for_invocation(active.invocation_id)
                    keys = ("execution_id", "lease_id", "attempt", "fence", "effect_id")
                    native_clean = bool(operations) and all(
                        op["state"] in {"not_launched", "cleaned"}
                        and op.get("receipt") == {"operation_id": op["operation_id"],
                            **{key: op[key] for key in ("invocation_id", *keys, "deadline")},
                            **({"launch": "not_launched"} if op["state"] == "not_launched"
                               else {"tree_cleanup": "confirmed"})}
                        and all(op[key] == getattr(effect, key) for key in keys)
                        for op in operations)
                    record["original_settlement"] = {"kernel_state": execution.state,
                        "effect_state": effect.state, "native_operations": operations}
                    checks["no_false_cleanup"] = bool(
                        execution.result is not None and effect.state == "committed"
                        and effect.execution_id == execution.execution_id
                        and (effect.attempt, effect.fence) == (execution.attempt, execution.fence)
                        and effect.recovery_id is None and native_clean
                        and active.invocation_id not in app._local_resource_owners
                        and replacement["owner"] != active.invocation_id
                        and not replacement["quarantined"])
                else:
                    missing.append("cancel_and_replace: no live-owner cleanup observation")
            try:
                record["active_output"] = active.run.wait(remaining(610))
                if policy != "cancel_and_replace":
                    checks[policy + "_active_output"] = record["active_output"] == "ACTIVE"
            except Exception as exc:
                record["active_exception"] = type(exc).__name__
                if policy != "cancel_and_replace":
                    checks[policy + "_active_output"] = False
            record["active_final"] = active.snapshot
            if policy == "cancel_and_replace":
                checks["original_cancelled"] = record["active_final"]["state"] == "cancelled"
                try:
                    record["replacement_output"] = fresh.run.wait(remaining(610))
                    record["replacement_final"] = fresh.snapshot
                    checks["cancel_replace_output"] = (
                        record["replacement_output"] == "REPLACEMENT"
                        and record["replacement_final"]["state"] == "succeeded"
                        and fresh.invocation_id in observations)
                except Exception as exc:
                    record["replacement_exception"] = type(exc).__name__
                    checks["cancel_replace_output"] = False
    required = {"queue_full_rejected", "exact_outputs", "separate_runs", "separate_budgets",
                "fifo", "native_session_resume", "private_workspace", "independent_key_overlap",
                "reject_busy", "reject_active_output", "replace_pending", "replace_output",
                "replace_pending_active_output", "cancel_requested", "no_false_cleanup",
                "original_cancelled", "cancel_replace_output"}
    missing.extend("unobserved check: " + key for key in sorted(required - checks.keys()))
    return ("failed" if any(not bool(value) for value in checks.values()) else "not_run" if missing else "passed"), facts


def native_foreground(output, executable, model=None, provider_resources=None):
    """Exercise the installed CLI in a separate foreground host process."""
    agents, adapter, model, facts = native_environment(executable, model, provider_resources)
    from dispatcher_sdk.agents.host import AgentClient, HostError
    state = output / "foreground-state"
    state.mkdir(mode=0o700)
    config = output / "foreground.yaml"
    config.write_text(json.dumps({"schema_version": 1, "defaults": {
        "runtime": {"model": model}, "budget": {"seconds": 600, "agent_calls": 8, "model_turns": 12}},
        "agents": {"worker": {"lifetime": "service", "trigger": {"mode": "message"}}}}), encoding="utf-8")
    checks, processes = {}, []
    facts.update(checks=checks, missing_checks=[])
    descriptor = state / "agent-host.json"
    started = time.monotonic()
    with tempfile.TemporaryDirectory(prefix="dispatcher-agent-provider-") as secret_dir:
        provider_path = Path(secret_dir) / "provider.json"
        if adapter.provider_config is not None:
            fd = os.open(provider_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as stream:
                json.dump(adapter.provider_config, stream)
        def launch(*, gated=False):
            command = [sys.executable, "-I", "-m", "dispatcher_sdk.agents", "serve", str(config),
                       "--state-dir", str(state), "--opencode", executable]
            if adapter.provider_config is not None:
                command.extend(["--provider-config", str(provider_path)])
            if gated:
                command = [sys.executable, "-I", str(fault_file), str(config), str(state), executable,
                    str(provider_path) if adapter.provider_config is not None else "", str(marker)]
            process = subprocess.Popen(command, cwd=secret_dir, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            processes.append(process)
            deadline = min(started + 3600, time.monotonic() + 60)
            while time.monotonic() < deadline:
                if process.poll() is not None:
                    raise RuntimeError("foreground host exited before descriptor publication")
                if descriptor.is_file():
                    return process
                time.sleep(.1)
            raise TimeoutError("foreground host did not publish descriptor")
        def wait_result(client, invocation):
            while time.monotonic() < started + 3600:
                result = client.wait(invocation, timeout=25)
                if not result.get("pending"):
                    return result
            raise TimeoutError("foreground scenario deadline exceeded")
        try:
            process = launch()
            client = AgentClient(state)
            client_code = ('import json,sys; from dispatcher_sdk.agents.host import AgentClient; '
                'print(json.dumps(AgentClient(sys.argv[1]).submit("worker", '
                '"Remember the secret word PLUM. Reply with the single token ONE, with no punctuation or other text.", request_id="host-one", session_key="A")))')
            first_submitted_at = time.time()
            child = subprocess.run([sys.executable, "-I", "-c", client_code, str(state)], cwd=secret_dir,
                                   capture_output=True, text=True, timeout=60, check=True)
            first = json.loads(child.stdout)
            checks["client_exited_host_alive"] = child.returncode == 0 and process.poll() is None
            first_result = wait_result(client, first["invocation_id"])
            second_submitted_at = time.time()
            second = client.submit("worker", "Reply with TWO- followed by the secret word I asked you to remember.",
                                   request_id="host-two", session_key="A")
            second_result = wait_result(client, second["invocation_id"])
            before = client.status(agent="worker")["worker"]
            client.stop(agent="worker", mode="drain")
            client.stop(mode="drain", timeout=10)
            checks["host_exit"] = process.wait(timeout=30) == 0 and not descriptor.exists()
            restarted = launch()
            stopped = client.status(agent="worker")["worker"]
            try:
                client.submit("worker", "blocked", request_id="host-blocked", session_key="A")
                checks["stopped_admission"] = False
            except HostError as exc:
                facts["stopped_refusal"] = {"type": type(exc).__name__, "code": str(exc)}
                checks["stopped_admission"] = str(exc) == "ServiceError" and not stopped["accepting"]
            client.resume("worker")
            third_submitted_at = time.time()
            third = client.submit("worker", "Reply with THREE- followed by the secret word I asked you to remember.",
                                  request_id="host-three", session_key="A")
            third_result = wait_result(client, third["invocation_id"])
            statuses = [client.status(invocation_id=item["invocation_id"]) for item in (first, second, third)]
            checks["different_run_ids"] = len({first["run_id"], second["run_id"], third["run_id"]}) == 3
            submission_times = (first_submitted_at, second_submitted_at, third_submitted_at)
            checks["independent_budgets"] = len({item["deadline"] for item in statuses}) == 3 and all(
                submitted <= item["deadline"] <= submitted + 900 and
                item["run"]["usage"]["agent_calls"]["spent"] >= 1 and
                item["run"]["usage"]["model_turns"]["spent"] >= 1 for item, submitted in zip(statuses, submission_times))
            checks["same_native_session"] = bool(statuses[0]["session_id"] and
                len({item["session_id"] for item in statuses}) == 1 and
                len({item["service"]["session_scope_id"] for item in statuses}) == 1)
            checks["service_id_persisted"] = bool(before and stopped and before["service_id"] == stopped["service_id"])
            checks["outputs_and_context"] = [first_result, second_result, third_result] == [
                {"state": "succeeded", "output": "ONE"}, {"state": "succeeded", "output": "TWO-PLUM"},
                {"state": "succeeded", "output": "THREE-PLUM"}]
            facts["calls"] = [{"submission": item, "result": result} for item, result in
                              zip((first, second, third), (first_result, second_result, third_result))]
            facts["service_before"], facts["service_after_restart"] = before, stopped
            facts["call_statuses"] = statuses
            facts["submission_times"] = submission_times
            checks["restarted_host_alive"] = restarted.poll() is None
            client.stop(mode="drain", timeout=10)
            checks["idle_restart_exit"] = restarted.wait(timeout=30) == 0
            # A separate programmatic host injects exactly one crash after the
            # ordinary runtime effect and Kernel result have committed, while
            # the next accepted message has no command. It does not alter the
            # adapter, its result, any database row, or the business calls.
            fault_code = r'''
import json, os, sys, time
from pathlib import Path
from dispatcher_sdk.agents import ApplicationSpec
from dispatcher_sdk.agents.host import AgentServer
from dispatcher_sdk.agents.opencode import OpenCodeAdapter
spec = ApplicationSpec.from_yaml(sys.argv[1])
provider = json.loads(Path(sys.argv[4]).read_text()) if sys.argv[4] else None
server = AgentServer(spec, state_dir=sys.argv[2], adapter=OpenCodeAdapter(sys.argv[3], provider))
native_execute = server.app.adapter.execute
def placed_execute(request, context):
    request_id = context.row['request_id']
    successor_id = {'crash-first': 'crash-second', 'cancel-owner': 'cancel-queued'}.get(request_id)
    if successor_id is not None:
        end = min(context.row['deadline'], time.time() + 60)
        while time.time() < end and not context.cancelled():
            successor = server.app.store.by_request(successor_id)
            if successor is not None:
                same_scope = successor['service']['session_scope_id'] == context.row['service']['session_scope_id']
                placed = (successor['command'] is None and same_scope
                    and ((request_id == 'crash-first' and successor['state'] == 'accepted'
                          and successor['service']['state'] == 'queued'
                          and successor['service']['owner'] == request.invocation_id)
                         or (request_id == 'cancel-owner' and successor['state'] == 'cancelled')))
                if placed:
                    break
            time.sleep(.05)
        else:
            raise TimeoutError('required durable successor placement not observed')
    return native_execute(request, context)
server.app.adapter.execute = placed_execute
original = server.app.store.finish
def finish(identity, state, result, **kwargs):
    original(identity, state, result, **kwargs)
    if state != 'succeeded': return
    row = server.app.store.get(identity)
    if row['request_id'] != 'crash-first': return
    second = server.app.store.by_request('crash-second')
    if second is None or second['command'] is not None or second['state'] != 'accepted': return
    if second['service']['state'] != 'queued': return
    snap = server.app.runtime.kernel.get(row['command']['execution_id'])
    effect = server.app.runtime.kernel.get_effect('runtime:' + identity)
    if (snap.state != 'succeeded' or snap.result is None or snap.result.status != 'succeeded'
        or effect.state != 'committed' or effect.name != 'agent.runtime'
        or effect.execution_id != snap.execution_id or effect.request != {'invocation_id': identity}
        or (effect.attempt, effect.fence) != (snap.attempt, snap.fence)
        or any(getattr(effect, k) is not None for k in ('recovery_id', 'recovery_decision', 'resolved_at', 'indeterminate_at'))): return
    marker = {'first': identity, 'first_request_id': row['request_id'], 'first_run': row['run_id'],
        'effect_id': effect.effect_id, 'lease_id': effect.lease_id, 'second': second['invocation_id'],
        'second_run': second['run_id'], 'second_deadline': second['deadline'],
        'second_created': second['created'], 'second_budget': second['config']['budget'],
        'second_sequence': second['service']['sequence'], 'session_scope_id': second['service']['session_scope_id'],
        'execution_id': snap.execution_id, 'attempt': snap.attempt, 'fence': snap.fence,
        'kernel_state': snap.state, 'kernel_result': snap.result.status, 'effect_state': effect.state,
        'effect_name': effect.name, 'recovery_metadata': None, 'second_command': None}
    path = Path(sys.argv[5]); fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, 'w') as out:
        json.dump(marker, out); out.flush(); os.fsync(out.fileno())
    os._exit(27)
server.app.store.finish = finish
server.serve_forever()
'''
            fault_file = Path(secret_dir) / "fault-host.py"
            fault_file.write_text(fault_code, encoding="utf-8")
            marker = output / "foreground-crash-marker.json"
            fault = subprocess.Popen([sys.executable, "-I", str(fault_file), str(config), str(state), executable,
                str(provider_path) if adapter.provider_config is not None else "", str(marker)],
                cwd=secret_dir, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            processes.append(fault)
            launch_end = min(started + 3600, time.monotonic() + 60)
            while not descriptor.exists() and fault.poll() is None and time.monotonic() < launch_end:
                time.sleep(.1)
            if not descriptor.exists() or fault.poll() is not None:
                raise RuntimeError("fault-injection host did not start")
            client.resume("worker")
            crash_first = client.submit("worker", "Remember the secret word QUARTZ. Reply with the single token CRASH-FIRST, with no punctuation or other text.",
                                        request_id="crash-first", session_key="C")
            crash_second = client.submit("worker", "Reply with CRASH-SECOND- followed by the secret word.",
                                         request_id="crash-second", session_key="C")
            end = min(started + 3600, time.monotonic() + 620)
            while fault.poll() is None and time.monotonic() < end:
                time.sleep(.1)
            if fault.poll() != 27 or not marker.is_file():
                raise RuntimeError("required committed-effect and queued-message crash window not observed")
            receipt = json.loads(marker.read_text(encoding="utf-8"))
            checks["exact_crash_window"] = (receipt["first"] == crash_first["invocation_id"] and
                receipt["second"] == crash_second["invocation_id"] and receipt["second_command"] is None)
            descriptor.unlink(missing_ok=True)  # The exact fault host has exited.
            recovered_host = launch(gated=True)
            recovered_first = wait_result(client, crash_first["invocation_id"])
            recovered_second = wait_result(client, crash_second["invocation_id"])
            after_first = client.status(invocation_id=crash_first["invocation_id"])
            after_second = client.status(invocation_id=crash_second["invocation_id"])
            checks["pending_queue_recovered"] = (recovered_first == {"state": "succeeded", "output": "CRASH-FIRST"}
                and recovered_second == {"state": "succeeded", "output": "CRASH-SECOND-QUARTZ"}
                and after_second["run_id"] == receipt["second_run"]
                and after_second["deadline"] == receipt["second_deadline"]
                and after_second["service"]["sequence"] == receipt["second_sequence"]
                and after_second["service"]["session_scope_id"] == receipt["session_scope_id"]
                and after_first["session_id"] == after_second["session_id"] != None
                and after_second["run"]["usage"]["agent_calls"]["spent"] >= 1
                and after_second["run"]["usage"]["model_turns"]["spent"] >= 1)
            facts["crash_recovery"] = {"receipt": receipt, "first": after_first, "second": after_second,
                                       "host_alive": recovered_host.poll() is None}
            owner = client.submit("worker", "Consider this request carefully, then reply with the single token ACTIVE-D, with no punctuation or other text.",
                                  request_id="cancel-owner", session_key="D")
            owner_status = None
            admission_end = min(started + 3600, time.monotonic() + 90)
            while time.monotonic() < admission_end:
                owner_status = client.status(invocation_id=owner["invocation_id"])
                if owner_status["service"]["state"] == "active" or owner_status["state"] in {
                        "succeeded", "failed", "cancelled", "recovery_required"}:
                    break
                time.sleep(.1)
            if not owner_status or owner_status["service"]["state"] != "active":
                facts["missing_checks"].append("cancellation: no live owner observed")
            else:
                queued = client.submit("worker", "Reply with the single token CANCELLED-D, with no punctuation or other text.",
                                       request_id="cancel-queued", session_key="D")
                queued_before = client.status(invocation_id=queued["invocation_id"])
                if queued_before["service"]["state"] != "queued":
                    facts["missing_checks"].append("cancellation: same-key request was not observed queued")
                else:
                    cancellation = client.cancel(queued["invocation_id"])
                    other = client.submit("worker", "Reply with the single token OTHER-E, with no punctuation or other text.",
                                          request_id="cancel-other", session_key="E")
                    queue_result = wait_result(client, queued["invocation_id"])
                    owner_result = wait_result(client, owner["invocation_id"])
                    other_result = wait_result(client, other["invocation_id"])
                    queued_after = client.status(invocation_id=queued["invocation_id"])
                    owner_after = client.status(invocation_id=owner["invocation_id"])
                    other_after = client.status(invocation_id=other["invocation_id"])
                    checks["cross_run_cancellation"] = (cancellation["invocation_id"] == queued["invocation_id"]
                        and bool(cancellation["cancel_requested"]) and queue_result["state"] == "cancelled"
                        and queued_after["run"]["usage"]["agent_calls"]["spent"] == 0
                        and queued_after["run"]["usage"]["model_turns"]["spent"] == 0
                        and owner_result == {"state": "succeeded", "output": "ACTIVE-D"}
                        and other_result == {"state": "succeeded", "output": "OTHER-E"}
                        and len({owner_after["run_id"], queued_after["run_id"], other_after["run_id"]}) == 3
                        and owner_after["deadline"] == owner_status["deadline"]
                        and owner_after["run"]["usage"]["agent_calls"]["spent"] >= 1
                        and other_after["run"]["usage"]["model_turns"]["spent"] >= 1)
                    facts["cancellation"] = {"owner_before": owner_status, "queued_before": queued_before,
                        "cancel_result": cancellation, "queued_result": queue_result, "queued_after": queued_after,
                        "owner_after": owner_after, "other_after": other_after}
                    # The host must finish all business before readback; no
                    # second dispatcher is started to repair or run requests.
                    client.stop(mode="drain", timeout=10)
                    checks["recovered_host_exit"] = recovered_host.wait(timeout=30) == 0 and not descriptor.exists()
                    if not checks["recovered_host_exit"]:
                        raise RuntimeError("recovered host did not drain and exit")
                    import sqlite3
                    expected = (first, second, third, crash_first, crash_second, owner, queued, other)
                    expected_ids = {item["invocation_id"] for item in expected}
                    with contextlib.closing(sqlite3.connect(f"file:{state / 'control.sqlite3'}?mode=ro", uri=True)) as db, db:
                        rows = db.execute("SELECT invocation_id,state FROM agent_requests").fetchall()
                        nodes = db.execute("SELECT invocation_id,state FROM agent_nodes").fetchall()
                        open_count = db.execute("SELECT count(*) FROM agent_plans WHERE closed=0").fetchone()[0]
                    terminal = {"succeeded", "failed", "cancelled", "recovery_required"}
                    checks["readback_precondition"] = (len(rows) == len(expected_ids)
                        and {item[0] for item in rows} == expected_ids and not nodes and open_count == 0
                        and all(item[1] in terminal for item in rows))
                    if not checks["readback_precondition"]:
                        raise RuntimeError("unfinished or unexpected request prevents readback")
                    import importlib.util
                    module_spec = importlib.util.spec_from_file_location(
                        "foreground_mailbox_evidence", Path(__file__).resolve().with_name("verify_agent_mailbox_native.py"))
                    mailbox = importlib.util.module_from_spec(module_spec)
                    module_spec.loader.exec_module(mailbox)
                    from dispatcher_sdk.execution_kernel.budget import BudgetEnvelope
                    app = agents.AgentApp(agents.ApplicationSpec.from_yaml(config), state_dir=state, adapter=adapter)
                    try:
                        readback = {}
                        for item in expected:
                            invocation = app.invocation(item["invocation_id"])
                            row = app.store.get(item["invocation_id"])
                            snap = mailbox.snapshot(app, invocation)
                            command = row["command"]
                            if command is not None:
                                execution = app.runtime.kernel.get(command["execution_id"])
                                limits = app.runtime.kernel.get_execution_limits(command["execution_id"])
                                envelope = BudgetEnvelope.from_dict(limits["envelope"]) if limits else None
                                snap["command_deadline_at"] = execution.command.deadline_at
                                snap["sdk_deadline_proven"] = bool(envelope and envelope.constraints
                                    and min(c.work_deadline_at for c in envelope.constraints) <= row["deadline"]
                                    and any(c.origin_id == "command:" + execution.execution_id
                                            and c.deadline_at == row["deadline"] for c in envelope.constraints)
                                    and execution.command.to_dict() == command)
                            else:
                                snap["command_deadline_at"] = None
                                snap["sdk_deadline_proven"] = None
                            readback[item["invocation_id"]] = snap
                        successful = (first, second, third, crash_first, crash_second, owner, other)
                        checks["ordinary_results_and_exact_native_cleanup"] = all(
                            mailbox.ordinary_success(readback[item["invocation_id"]]) for item in successful)
                        def original_budget(snap):
                            frozen = snap["frozen_budget"]
                            return (frozen["seconds"] == 600 and frozen["agent_calls"] == 8
                                and frozen["model_turns"] == 12 and snap["deadline"] == snap["created"] + 600
                                and all(0 <= snap["usage"][unit]["spent"] <= frozen[unit]
                                        and snap["usage"][unit]["reserved"] == 0
                                        and snap["usage"][unit]["unknown_count"] == 0
                                        for unit in ("agent_calls", "model_turns")))
                        checks["exact_original_budgets"] = all(original_budget(snap) for snap in readback.values())
                        checks["exact_sdk_command_and_limits"] = all(
                            readback[item["invocation_id"]]["command_deadline_at"] == readback[item["invocation_id"]]["deadline"]
                            and readback[item["invocation_id"]]["sdk_deadline_proven"] for item in successful)
                        checks["ipc_identity_matches_readback"] = all(
                            all(readback[item["invocation_id"]][key] == before_status[key]
                                for key in ("invocation_id", "run_id", "deadline"))
                            for item, before_status in zip((first, second, third), statuses))
                        recovered_original = readback[crash_first["invocation_id"]]
                        original_effect = recovered_original["effect"]
                        original_execution = recovered_original["execution"]
                        operations = recovered_original["native_operations"]
                        identity_keys = ("effect_id", "execution_id", "lease_id", "attempt", "fence")
                        checks["crash_original_exact_effect_identity"] = (
                            recovered_original["invocation_id"] == receipt["first"] == crash_first["invocation_id"]
                            and recovered_original["request_id"] == receipt["first_request_id"] == "crash-first"
                            and recovered_original["run_id"] == receipt["first_run"] == crash_first["run_id"]
                            and original_effect is not None and original_execution is not None
                            and all(original_effect[key] == receipt[key] for key in identity_keys)
                            and all(original_execution[key] == receipt[key] for key in ("execution_id", "attempt", "fence"))
                            and len(operations) == 1
                            and all(operations[0].get(key) == receipt[key]
                                    and (operations[0].get("receipt") or {}).get(key) == receipt[key]
                                    for key in identity_keys)
                            and mailbox.cleanup_exact(recovered_original))
                        successor = readback[crash_second["invocation_id"]]
                        checks["queued_crash_original_identity_and_budget"] = (
                            successor["invocation_id"] == receipt["second"] and successor["run_id"] == receipt["second_run"]
                            and successor["deadline"] == receipt["second_deadline"]
                            and successor["created"] == receipt["second_created"]
                            and successor["frozen_budget"] == receipt["second_budget"])
                        cancelled = readback[queued["invocation_id"]]
                        finish = cancelled["finish_receipt"]
                        checks["queued_cancel_exact_sdk_finish"] = (cancelled["state"] == "cancelled"
                            and cancelled["run_id"] == queued_before["run_id"]
                            and cancelled["deadline"] == queued_before["deadline"]
                            and cancelled["command_execution_id"] is None and cancelled["effect"] is None
                            and cancelled["native_operations"] == [] and not cancelled["stable_execution_present"]
                            and all(cancelled["usage"][unit]["spent"] == 0 for unit in ("agent_calls", "model_turns"))
                            and bool(finish and finish["state"] == "cancelled" and finish["run_id"] == cancelled["run_id"]
                                     and finish["command_id"] == "finish:" + cancelled["invocation_id"]))
                        facts["sdk_readback"] = readback
                    finally:
                        app.close()
        except Exception as exc:
            facts["failure_type"] = type(exc).__name__
            facts["exception_locations"] = exception_locations(exc)
            facts["missing_checks"].append("foreground scenario did not reach all required checks")
            return "failed", facts
        finally:
            facts["host_cleanup"] = []
            for process in processes:
                forced = False
                if process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=30)
                    except subprocess.TimeoutExpired:
                        forced = True
                        process.kill()
                        process.wait(timeout=10)
                facts["host_cleanup"].append({"pid": process.pid, "exit_code": process.returncode,
                    "forced_kill": forced, "descendant_cleanup": "unknown" if forced or process.returncode != 0 else "host_exit"})
            # The descriptor is a bearer credential; withdraw a stale one only
            # after every host we launched has exited.
            descriptor.unlink(missing_ok=True)
    required = {"client_exited_host_alive", "crash_original_exact_effect_identity",
                "cross_run_cancellation", "different_run_ids", "exact_crash_window",
                "exact_original_budgets", "exact_sdk_command_and_limits", "host_exit",
                "idle_restart_exit", "independent_budgets", "ipc_identity_matches_readback",
                "ordinary_results_and_exact_native_cleanup", "outputs_and_context",
                "pending_queue_recovered", "queued_cancel_exact_sdk_finish",
                "queued_crash_original_identity_and_budget", "readback_precondition",
                "recovered_host_exit", "restarted_host_alive", "same_native_session",
                "service_id_persisted", "stopped_admission"}
    facts["missing_checks"].extend("unobserved check: " + key for key in sorted(required - checks.keys()))
    return ("failed" if any(not bool(value) for value in checks.values()) else "not_run" if facts["missing_checks"] else "passed"), facts


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--list", action="store_true")
    parser.add_argument("--case", choices=list(CASES), action="append")
    parser.add_argument("--layer", choices=("unit", "integration", "native", "all"), default="all")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--opencode", default=os.environ.get("DISPATCHER_OPENCODE_EXECUTABLE", "opencode"))
    parser.add_argument("--model", help="Explicit provider/model for the native synthetic test")
    parser.add_argument("--provider-resources", type=Path, help="Host-only resource file; consume its CLIProxyAPI block")
    args = parser.parse_args()
    if args.list:
        for identity, title in CASES.items():
            print(identity, title)
        return 0
    if args.output is None:
        parser.error("--output is required when running cases")
    output = args.output.absolute()
    output.mkdir(parents=True, exist_ok=False)
    reports = {key: {"status": "not_run", "scenario": title} for key, title in CASES.items()}
    graph_result = None
    group_result = None
    for identity in args.case or list(CASES):
        row = reports[identity]
        row.update({"started": timestamp(), "layer": args.layer,
                    "platform": platform.system(), "architecture": platform.machine(),
                    "python": platform.python_version(), "command": [sys.executable, *sys.argv]})
        try:
            if identity == "G01":
                status, facts = configuration_case(output)
                evidence = output / (identity + ".json")
                evidence.write_text(json.dumps(facts, ensure_ascii=False, indent=2), encoding="utf-8")
                row.update(status=status, evidence=str(evidence))
            elif identity == "G02" and args.layer in {"native", "all"}:
                status, facts = native_call(output, args.opencode, args.model, args.provider_resources)
                evidence = output / (identity + ".json")
                evidence.write_text(json.dumps(facts, ensure_ascii=False, indent=2), encoding="utf-8")
                row.update(status=status, evidence=str(evidence))
            elif identity in {"G03", "G04"} and args.layer in {"native", "all"}:
                if graph_result is None:
                    try:
                        graph_result = native_dependencies(output, args.opencode, args.model, args.provider_resources)
                    except Exception as exc:
                        graph_result = ('failed', {'exception_type': type(exc).__name__,
                            'exception_locations': exception_locations(exc)})
                status, facts = graph_result
                facts = dict(facts)
                if identity == "G03" and status == "passed":
                    race_valid, race = native_path_race(output)
                    facts["path_race"] = race
                    if not facts.get("files_valid") or not race_valid:
                        status = "failed"
                if identity == "G04":
                    facts['graph_scenario_status'] = status
                    facts['duplicate_dependency_event_redelivery'] = 'not_run'
                    if status == 'passed':
                        # Stable root request replay is not dependency-event
                        # redelivery. Retain the real graph evidence without
                        # claiming the whole G04 contract from this scenario.
                        status = 'not_run'
                evidence = output / (identity + ".json")
                evidence.write_text(json.dumps(facts, ensure_ascii=False, indent=2), encoding="utf-8")
                row.update(status=status, evidence=str(evidence))
            elif identity in {"G05", "G06"} and args.layer in {"native", "all"}:
                if group_result is None:
                    try:
                        group_result = native_groups_rework(output, args.opencode, args.model, args.provider_resources)
                    except Exception as exc:
                        group_result = ('failed', {'exception_type': type(exc).__name__,
                            'exception_locations': exception_locations(exc),
                            'dispatch_milestones_file': str(output / 'dispatch-milestones.json'),
                            'dispatch_milestones_note': 'Expected diagnostic path; missing file is unknown.'})
                status, facts = group_result
                if identity == "G06":
                    facts = dict(facts)
                    facts["group_scenario_status"] = status
                    facts["g06_missing_native_checks"] = [
                        "ambiguous implicit reference after native group-created instances",
                        "missing required member output prevents native group consumer admission",
                    ]
                    if not facts.get("native_cleanup", {}).get("all_valid"):
                        facts["g06_missing_native_checks"].append("exact native cleanup receipts for every operation")
                    if status == "passed":
                        # The scenario includes an unclosed-group native denial,
                        # but its ambiguity check calls the resolver directly.
                        # A passing partial scenario cannot establish all G06.
                        status = "not_run"
                evidence = output / (identity + ".json")
                evidence.write_text(json.dumps(facts, ensure_ascii=False, indent=2), encoding="utf-8")
                row.update(status=status, evidence=str(evidence))
            elif identity == "G11" and args.layer in {"native", "all"}:
                status, facts = native_knowledge(output, args.opencode, args.model, args.provider_resources)
                evidence = output / (identity + ".json")
                evidence.write_text(json.dumps(facts, ensure_ascii=False, indent=2), encoding="utf-8")
                row.update(status=status, evidence=str(evidence))
            elif identity == "G07" and args.layer in {"native", "all"}:
                status, facts = native_calls(output, args.opencode, args.model, args.provider_resources)
                evidence = output / (identity + ".json")
                evidence.write_text(json.dumps(facts, ensure_ascii=False, indent=2), encoding="utf-8")
                row.update(status=status, evidence=str(evidence))
            elif identity == "G08" and args.layer in {"native", "all"}:
                status, facts = native_goal(output, args.opencode, args.model, args.provider_resources)
                evidence = output / (identity + ".json")
                evidence.write_text(json.dumps(facts, ensure_ascii=False, indent=2), encoding="utf-8")
                row.update(status=status, evidence=str(evidence))
            elif identity in {"G09", "G10"} and args.layer in {"native", "all"}:
                case = native_service if identity == "G09" else native_foreground
                status, facts = case(output, args.opencode, args.model, args.provider_resources)
                evidence = output / (identity + ".json")
                evidence.write_text(json.dumps(facts, ensure_ascii=False, indent=2), encoding="utf-8")
                row.update(status=status, evidence=str(evidence))
            elif identity == "G13":
                status, facts = isolation_contract(output)
                evidence = output / (identity + ".json")
                evidence.write_text(json.dumps(facts, ensure_ascii=False, indent=2), encoding="utf-8")
                row.update(status=status, evidence=str(evidence))
            else:
                row["limitation"] = "Verifier case/layer has not been implemented; this is not acceptance evidence"
        except Exception as exc:
            row.update(status="failed", exception_type=type(exc).__name__,
                       exception_locations=exception_locations(exc))
            if identity in {"G09", "G10"}:
                row["limitation"] = "Scenario aborted before all service checks could be recorded; no acceptance established."
        row.update(ended=timestamp(), exit_code=0 if row["status"] == "passed" else 1)
    (output / "acceptance.json").write_text(json.dumps(reports, ensure_ascii=False, indent=2), encoding="utf-8")
    for identity in args.case or list(CASES):
        print(identity, reports[identity]["status"])
    return 0 if all(reports[key]["status"] == "passed" for key in args.case or list(CASES)) else 1


if __name__ == "__main__":
    raise SystemExit(main())
