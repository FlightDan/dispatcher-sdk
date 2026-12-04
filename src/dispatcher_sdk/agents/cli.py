"""Configuration, one-shot execution, diagnostics, and foreground-host commands for Agent control."""
import argparse
from contextlib import ExitStack
import json
import math
import os
import stat
from pathlib import Path
import signal
import sqlite3
import sys
import tempfile

from .preflight import PreflightError, run_preflight
from .spec import ApplicationSpec, AgentConfigurationError


def _inspect_dependency_receipts(db, delivery):
    """Check delivery relationships without reporting identifiers or contents."""
    if db.execute('''SELECT 1 FROM agent_dependency_receipts r
                     LEFT JOIN agent_dependency_events e ON e.event_id=r.event_id
                     WHERE e.event_id IS NULL LIMIT 1''').fetchone():
        raise delivery.DependencyDeliveryError('invalid dependency receipt state')
    for (event_id,) in db.execute('SELECT event_id FROM agent_dependency_events WHERE targets IS NOT NULL'):
        delivery._sealed_targets(db, event_id)
    rows = db.execute('''SELECT scope,generation,owner,lease_id,lease_until,consumed,outcome,
                                acknowledged,ack_owner,ack_generation,ack_lease_id,ack_epoch
                         FROM agent_dependency_receipts''')
    for scope, generation, owner, lease_id, deadline, consumed, outcome, ack, ack_owner, ack_gen, ack_id, ack_epoch in rows:
        valid_id = lambda value: type(value) is str and bool(value.strip())
        if type(generation) is not int or generation < 0:
            raise delivery.DependencyDeliveryError('invalid dependency receipt state')
        lease = (owner, lease_id, deadline)
        ack_fields = (ack_owner, ack_gen, ack_id, ack_epoch)
        valid_lease = (all(value is None for value in lease) or
                       (valid_id(owner) and valid_id(lease_id) and type(deadline) in (int, float)
                        and math.isfinite(deadline) and deadline > 0 and generation > 0))
        valid_ack = (all(value is None for value in ack_fields) if ack == 0 else
                     (valid_id(ack_owner) and type(ack_gen) is int and ack_gen == generation
                      and valid_id(ack_id) and valid_id(ack_epoch) and generation > 0
                      and all(value is None for value in lease)))
        try:
            valid_outcome = (outcome is None if consumed == 0 else
                             type(outcome) is str and delivery.encode(json.loads(outcome)) == outcome)
        except (ValueError, TypeError, OverflowError, RecursionError):
            valid_outcome = False
        if (not valid_id(scope)
                or type(consumed) is not int or consumed not in (0, 1)
                or type(ack) is not int or ack not in (0, 1) or (ack and not consumed)
                or not valid_lease or not valid_ack or not valid_outcome):
            raise delivery.DependencyDeliveryError('invalid dependency receipt state')


def _inspect_dependency_store(state_dir):
    """Inspect one consistent read-only snapshot without acquiring a host lock."""
    from . import dependency_delivery as delivery
    from .state_inspection import _connect_ro, _normalize_state_dir
    directory = _normalize_state_dir(state_dir)
    info = directory.lstat()
    if (not stat.S_ISDIR(info.st_mode) or (os.name != 'nt' and
            (info.st_uid != os.getuid() or info.st_mode & 0o077))):
        raise PermissionError('inspection requires an existing private host state directory')
    path = directory / 'control.sqlite3'
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or (os.name != 'nt' and info.st_uid != os.getuid()):
        raise PermissionError('inspection requires a regular host-owned control store')
    try:
        db = _connect_ro(path, timeout=5.0)
        try:
            db.execute('BEGIN')
            objects = delivery._objects(db)
            if not objects:
                delivery._legacy_structure(db)
                delivery._validate_legacy_plans(db)
                return {'state': 'legacy', 'schema_initialized': False, 'dependency_schema_version': None,
                        'plan_modes': None, 'unsealed_events': None, 'unacknowledged_receipts': None}
            delivery._validate(db)
            delivery.validate_plan_modes(db)
            _inspect_dependency_receipts(db, delivery)
            counts = {'legacy_scan': 0, 'event': 0}
            for mode, count in db.execute('SELECT mode,COUNT(*) FROM agent_dependency_plan_modes GROUP BY mode'):
                counts[mode] = count
            unsealed = db.execute('SELECT COUNT(*) FROM agent_dependency_events WHERE targets IS NULL').fetchone()[0]
            unacknowledged = db.execute('SELECT COUNT(*) FROM agent_dependency_receipts WHERE acknowledged=0').fetchone()[0]
            return {'state': 'initialized', 'schema_initialized': True, 'dependency_schema_version': delivery._VERSION,
                    'plan_modes': counts, 'unsealed_events': unsealed,
                    'unacknowledged_receipts': unacknowledged}
        finally:
            db.close()
    except sqlite3.DatabaseError as exc:
        raise delivery.DependencyDeliveryError('invalid control store') from exc


def _serve_with_signals(server_factory):
    """Own setup and close through the server's ownership guard.

    An asynchronous exception between a factory returning and assignment is
    not made atomic by this helper; constructor-level ownership is required
    to close that interpreter-level window.
    """
    from .host import HostTeardownError

    previous = {}
    server = None
    original = None
    cleanup_errors = []

    def stop_signal(_signum, _frame):
        server.request_stop(mode='drain', timeout=10)

    try:
        server = server_factory()
        for sig in (signal.SIGINT, signal.SIGTERM):
            previous[sig] = signal.getsignal(sig)
            signal.signal(sig, stop_signal)
        server.serve_forever()
    except BaseException as exc:
        original = exc
    finally:
        for sig, handler in previous.items():
            try:
                signal.signal(sig, handler)
            except BaseException as exc:
                cleanup_errors.append(('signal_restore', exc))
        if server is not None:
            try:
                # close() refuses uncertain HTTP cleanup, without retrying a join.
                server.close()
            except BaseException as exc:
                cleanup_errors.append(('server_close', exc))
    errors = ([original] if original is not None else []) + [error for _, error in cleanup_errors]
    if errors:
        priority = next((error for error in errors if not isinstance(error, Exception)), errors[0])
        if len(errors) > 1:
            evidence = HostTeardownError(original, cleanup_errors)
            evidence.previous_cause = priority.__cause__
            raise priority.with_traceback(priority.__traceback__) from evidence
        raise priority.with_traceback(priority.__traceback__)


def _load_cli_spec(file_path, *, model=None, allow_internal_calls=False):
    from .application import _coerce_agent_spec

    if file_path is not None:
        base_spec = ApplicationSpec.from_yaml(file_path)
        return _coerce_agent_spec(
            base_spec,
            model=model,
            allow_internal_calls=allow_internal_calls,
        )
    if model is not None:
        return _coerce_agent_spec(
            None,
            model=model,
            allow_internal_calls=allow_internal_calls,
        )
    return None


def _read_cli_prompt(raw_prompt):
    if raw_prompt is not None:
        return raw_prompt
    if not sys.stdin.isatty():
        text = sys.stdin.read()
        if text:
            return text
    return None


def _emit_run_error(args, *, code, message, help_text=None, details=None):
    if getattr(args, "json", False):
        payload = {"ok": False, "code": code, "error": message}
        if help_text:
            payload["help"] = help_text
        if details is not None:
            payload.update(details)
        print(json.dumps(payload, ensure_ascii=False))
    else:
        print(message, file=sys.stderr)
        if help_text:
            print(f"Hint: {help_text}", file=sys.stderr)


def classify_cli_error(exc):
    """Map an internal SDK/storage/OS exception to a stable code and credential-safe prompt."""
    from ..application_budget import BudgetError
    from ..execution_kernel.errors import StorageIsolationError
    from ..execution_kernel.settlement import SettlementBindingError
    from ..orchestrator.contracts import OrchestrationError
    from .dependency_delivery import DependencyDeliveryError
    from .permissions import PermissionRevokedError
    from .services import ServiceError
    from .store import AgentConflictError
    from .task_instances import TaskInstanceError
    from .triggers import TriggerError

    exc_name = type(exc).__name__
    msg = str(exc)
    low = msg.lower()

    if isinstance(exc, PreflightError):
        return (
            "PREFLIGHT_FAILED",
            msg,
            None,
            {"diagnostics": [item.to_dict() for item in exc.diagnostics]},
        )
    if isinstance(exc, AgentConfigurationError):
        return (
            "CFG_INVALID",
            msg,
            "Verify the YAML configuration and CLI options with 'dispatcher-agents validate'.",
            {"exception_type": exc_name},
        )
    if isinstance(exc, (ServiceError, DependencyDeliveryError, TaskInstanceError, TriggerError)):
        code = "STORE_UPGRADE_REQUIRED" if "upgrade" in low or "missing" in low else "STORE_SCHEMA_INCOMPATIBLE"
        return (
            code,
            "Agent control store component failed schema validation or requires an explicit upgrade.",
            "Stop any running host, run 'dispatcher-agents doctor --json', and run 'dispatcher-agents upgrade-state-dir --state-dir <DIR>'.",
            {"exception_type": exc_name},
        )
    if isinstance(exc, StorageIsolationError):
        code = "STORE_SCHEMA_INCOMPATIBLE" if "schema" in low else "STORAGE_ISOLATION_ERROR"
        return (
            code,
            "Execution Kernel storage rejected startup due to schema or isolation mismatch.",
            "Stop any running host, inspect versions with 'dispatcher-agents doctor --json', and upgrade with 'dispatcher-agents upgrade-state-dir'.",
            {"exception_type": exc_name},
        )
    if isinstance(exc, OrchestrationError):
        code = "STORE_SCHEMA_INCOMPATIBLE" if "schema" in low else "ORCHESTRATION_ERROR"
        return (
            code,
            "Orchestrator storage rejected startup due to schema or state validation failure.",
            "Run 'dispatcher-agents doctor --json' to inspect Orchestrator schema versions and upgrade instructions.",
            {"exception_type": exc_name},
        )
    if isinstance(exc, SettlementBindingError):
        return (
            "STORE_JOURNAL_BINDING_ERROR",
            "Companion settlement or provenance delivery journal is missing or does not match this state directory.",
            "Preserve the original state directory path and all companion .delivery.sqlite3 and .settlements.sqlite3 files.",
            {"exception_type": exc_name},
        )
    if isinstance(exc, BudgetError):
        return (
            "STORE_BUDGET_ERROR",
            "Application budget ledger rejected startup or budget validation.",
            "Run 'dispatcher-agents doctor --json' to inspect budget.sqlite3 status.",
            {"exception_type": exc_name},
        )
    if isinstance(exc, PermissionRevokedError):
        return (
            "PERMISSION_REVOKED",
            "Agent permissions are currently revoked in this state directory.",
            "Inspect permissions with 'dispatcher-agents permissions-status' and restore if safe.",
            {"exception_type": exc_name},
        )
    if isinstance(exc, AgentConflictError):
        return (
            "REQUEST_CONFLICT",
            "Request identity conflicts with an existing invocation using different parameters.",
            "Use a new --request-id or supply matching request parameters.",
            {"exception_type": exc_name},
        )
    if isinstance(exc, PermissionError):
        return (
            "STATE_DIR_PERMISSION_DENIED",
            "State directory or database failed ownership, symlink, or permission checks.",
            "Ensure --state-dir and its files are regular files/directories owned by the host user with mode 0700.",
            {"exception_type": exc_name},
        )
    if isinstance(exc, sqlite3.Error):
        code = (
            "STORAGE_CORRUPT"
            if isinstance(exc, sqlite3.DatabaseError) and not isinstance(exc, sqlite3.OperationalError)
            else "STORAGE_IO_ERROR"
        )
        return (
            code,
            f"SQLite storage operation failed ({exc_name}).",
            "Check disk space and permissions, and run 'dispatcher-agents doctor --json' on the state directory.",
            {"exception_type": exc_name},
        )
    if isinstance(exc, RuntimeError) and "another agent host owns this state directory" in low:
        return (
            "STATE_DIR_LOCKED",
            "Another agent host process holds the exclusive lock on this state directory.",
            "Wait for or stop the active host, or select a different --state-dir.",
            {"exception_type": exc_name},
        )
    if isinstance(exc, ValueError) and ("explicit upgrade required" in low or "upgrade_agent_store" in low):
        return (
            "STORE_UPGRADE_REQUIRED",
            "Agent control store schema requires an explicit upgrade before opening.",
            "Stop the host, run 'dispatcher-agents doctor --json', and run 'dispatcher-agents upgrade-state-dir --state-dir <DIR>'.",
            {"exception_type": exc_name},
        )
    if isinstance(exc, ValueError) and ("agent control schema" in low or "knowledge schema" in low or "knowledge store" in low):
        return (
            "STORE_SCHEMA_INCOMPATIBLE",
            "State directory contains an incompatible or incomplete control or knowledge store schema.",
            "Run 'dispatcher-agents doctor --json' to inspect component schema versions.",
            {"exception_type": exc_name},
        )
    if isinstance(exc, TimeoutError):
        return (
            "STARTUP_TIMEOUT",
            "Agent host startup or storage operation timed out.",
            "Check for stale locks or SQLite contention and run 'dispatcher-agents doctor --json'.",
            {"exception_type": exc_name},
        )
    if isinstance(exc, OSError):
        details = {"exception_type": exc_name}
        if exc.errno is not None:
            details["errno"] = exc.errno
        return (
            "IO_ERROR",
            f"Filesystem I/O error occurred ({exc_name}).",
            "Verify directory path, permissions, and available disk space.",
            details,
        )
    return (
        "STARTUP_FAILED",
        f"Agent host operation failed ({exc_name}).",
        "Run 'dispatcher-agents doctor --json' to inspect configuration and state directory diagnostics.",
        {"exception_type": exc_name},
    )


def _execute_run(args, *, adapter=None):
    from .application import AgentApp, AgentExecutionError
    from .opencode import OpenCodeAdapter

    if args.timeout is None or not math.isfinite(args.timeout) or args.timeout <= 0:
        _emit_run_error(args, code="INVALID_TIMEOUT", message="timeout must be a finite positive number")
        return 2

    try:
        spec = _load_cli_spec(
            args.file,
            model=args.model,
            allow_internal_calls=args.allow_internal_calls,
        )
    except AgentConfigurationError as exc:
        _emit_run_error(args, code="CFG_INVALID", message=str(exc))
        return 2
    base_dir = Path(args.file).absolute().parent if args.file else Path.cwd()
    effective_adapter = adapter if adapter is not None else OpenCodeAdapter(args.opencode)

    # Determine target role (if spec is valid) before preflight so target_agent checks apply.
    target_agent = args.agent
    if spec is not None and target_agent is None:
        role_names = list(spec.to_dict()["agents"])
        if len(role_names) == 1:
            target_agent = role_names[0]
        else:
            _emit_run_error(
                args,
                code="AGENT_REQUIRED",
                message=f"--agent is required when multiple agents are configured: {', '.join(sorted(role_names))}",
            )
            return 2

    prompt = _read_cli_prompt(args.prompt)
    if prompt is None:
        has_prompt_file = False
        if spec is not None and target_agent is not None:
            agents_map = spec.to_dict()["agents"]
            if target_agent in agents_map and agents_map[target_agent].get("prompt"):
                has_prompt_file = True
        if not has_prompt_file:
            _emit_run_error(
                args,
                code="PROMPT_MISSING",
                message="a prompt argument or piped stdin is required",
            )
            return 2

    # Side-effect-free preflight BEFORE creating ephemeral/persistent state_dir or SQLite files.
    if not args.no_preflight:
        check_sd = None if args.ephemeral else Path(args.state_dir).absolute()
        diagnostics = run_preflight(
            spec,
            state_dir=check_sd,
            base_dir=base_dir,
            adapter=effective_adapter,
            opencode_binary=args.opencode,
            check_env=True,
            check_state_dir=(not args.ephemeral),
            target_agent=target_agent,
        )
        if any(item.severity == "error" for item in diagnostics):
            err = PreflightError(diagnostics)
            _emit_run_error(
                args,
                code="PREFLIGHT_FAILED",
                message=str(err),
                details={"diagnostics": [item.to_dict() for item in diagnostics]},
            )
            return 2
    elif spec is None:
        _emit_run_error(
            args,
            code="CFG_MODEL_MISSING",
            message="either --file or --model is required",
        )
        return 2

    try:
        with ExitStack() as stack:
            if args.ephemeral:
                ephemeral_dir = stack.enter_context(tempfile.TemporaryDirectory(prefix="dispatcher-agents-"))
                os.chmod(ephemeral_dir, 0o700)
                state_dir = Path(ephemeral_dir)
            else:
                state_dir = Path(args.state_dir).absolute()

            app = AgentApp(
                spec,
                state_dir=state_dir,
                adapter=effective_adapter,
                base_dir=base_dir,
                preflight=False,
            )
            inv = None
            exit_code = None
            pending_output = None
            pending_error = None
            try:
                app.start()
                inv = app.invoke(target_agent, prompt, request_id=args.request_id)
                output = inv.wait(timeout=args.timeout)
                pending_output = (inv.invocation_id, inv.run.run_id, output)
                exit_code = 0
            except AgentExecutionError as exc:
                pending_error = (
                    "EXECUTION_FAILED",
                    str(exc),
                    {
                        "invocation_id": None if inv is None else inv.invocation_id,
                        "state": exc.snapshot.get("state"),
                        "completion_state": exc.completion_state,
                    },
                )
                exit_code = 3
            except TimeoutError as exc:
                if inv is not None:
                    try:
                        inv.cancel()
                    except Exception:
                        pass
                pending_error = (
                    "TIMEOUT",
                    str(exc),
                    {"invocation_id": None if inv is None else inv.invocation_id},
                )
                exit_code = 4
            except KeyboardInterrupt:
                if inv is not None:
                    try:
                        inv.cancel()
                    except Exception:
                        pass
                pending_error = (
                    "INTERRUPTED",
                    "interrupted; invocation cancellation requested",
                    {"invocation_id": None if inv is None else inv.invocation_id},
                )
                exit_code = 130
            finally:
                try:
                    app.close()
                except Exception as close_exc:
                    if exit_code in (4, 130):
                        if pending_error is not None:
                            err_code, err_msg, err_details = pending_error
                            err_details = {**err_details, "cleanup_incomplete": True}
                            pending_error = (err_code, err_msg, err_details)
                        if not args.json:
                            print(
                                f"warning: host cleanup incomplete after interrupt/timeout: {type(close_exc).__name__}: {close_exc}",
                                file=sys.stderr,
                            )
                    else:
                        raise
            if exit_code == 0 and pending_output is not None:
                inv_id, run_id, output = pending_output
                if args.json:
                    print(
                        json.dumps(
                            {
                                "ok": True,
                                "agent": target_agent,
                                "invocation_id": inv_id,
                                "run_id": run_id,
                                "output": output,
                            },
                            ensure_ascii=False,
                        )
                    )
                else:
                    if isinstance(output, str):
                        print(output)
                    else:
                        print(json.dumps(output, ensure_ascii=False))
                return 0
            assert exit_code is not None and pending_error is not None
            err_code, err_msg, err_details = pending_error
            _emit_run_error(args, code=err_code, message=err_msg, details=err_details)
            return exit_code
    except (OSError, ValueError, RuntimeError, sqlite3.Error) as exc:
        code, msg, help_text, details = classify_cli_error(exc)
        _emit_run_error(args, code=code, message=msg, help_text=help_text, details=details)
        return 2


def _execute_doctor(args, *, adapter=None):
    try:
        spec = _load_cli_spec(
            args.file,
            model=args.model,
            allow_internal_calls=args.allow_internal_calls,
        )
    except AgentConfigurationError as exc:
        code, msg, help_text, details = classify_cli_error(exc)
        _emit_run_error(args, code=code, message=msg, help_text=help_text, details=details)
        return 2
    base_dir = Path(args.file).absolute().parent if args.file else Path.cwd()
    try:
        diagnostics = run_preflight(
            spec,
            state_dir=Path(args.state_dir).absolute(),
            base_dir=base_dir,
            adapter=adapter,
            opencode_binary=args.opencode,
            check_env=True,
            check_state_dir=True,
            target_agent=args.agent,
        )
    except (OSError, ValueError, RuntimeError, sqlite3.Error) as exc:
        code, msg, help_text, details = classify_cli_error(exc)
        _emit_run_error(args, code=code, message=msg, help_text=help_text, details=details)
        return 2
    has_errors = any(item.severity == "error" for item in diagnostics)
    if args.json:
        print(
            json.dumps(
                {
                    "ok": not has_errors,
                    "diagnostics": [item.to_dict() for item in diagnostics],
                },
                ensure_ascii=False,
            )
        )
    elif diagnostics:
        print("\n\n".join(item.format() for item in diagnostics), file=sys.stderr if has_errors else sys.stdout)
    else:
        print("All preflight checks passed.")
    return 2 if has_errors else 0


def main(argv=None):
    parser = argparse.ArgumentParser(prog='dispatcher-agents')
    commands = parser.add_subparsers(dest='command', required=True)

    run_cmd = commands.add_parser('run', help='Run a single agent invocation and wait for its result')
    run_cmd.add_argument('prompt', nargs='?', help='Prompt text (falls back to stdin if piped)')
    run_cmd.add_argument('-f', '--file', help='Path to agents YAML configuration')
    run_cmd.add_argument('-a', '--agent', help='Target agent role name (optional for single-agent specs)')
    run_cmd.add_argument('-m', '--model', help='Default provider/model (e.g. openai/gpt-4o)')
    run_cmd.add_argument('--state-dir', default='./.dispatcher-state', help='Host state directory (default: ./.dispatcher-state)')
    run_cmd.add_argument('--ephemeral', action='store_true', help='Use an isolated temporary state directory')
    run_cmd.add_argument('--timeout', type=float, default=300.0, help='Wait timeout in seconds (default: 300)')
    run_cmd.add_argument('--request-id', help='Explicit idempotent request ID')
    run_cmd.add_argument('--json', action='store_true', help='Emit machine-readable JSON output')
    run_cmd.add_argument('--no-preflight', action='store_true', help='Skip preflight checks before running')
    run_cmd.add_argument('--opencode', default='opencode', help='Path or name of opencode executable')
    run_cmd.add_argument('--allow-internal-calls', action='store_true', help="Inject '*' into every role's access.invoke and access.send")

    doctor = commands.add_parser('doctor', help='Run side-effect-free configuration and environment preflight checks')
    doctor.add_argument('-f', '--file', help='Path to agents YAML configuration')
    doctor.add_argument('-a', '--agent', help='Target agent role name to check')
    doctor.add_argument('-m', '--model', help='Default provider/model to check')
    doctor.add_argument('--state-dir', default='./.dispatcher-state', help='Host state directory to inspect')
    doctor.add_argument('--opencode', default='opencode', help='Path or name of opencode executable')
    doctor.add_argument('--allow-internal-calls', action='store_true', help="Compile spec with internal calls allowed")
    doctor.add_argument('--json', action='store_true', help='Emit machine-readable JSON diagnostics')

    validate = commands.add_parser('validate', help='Validate configuration without starting agents')
    validate.add_argument('path')
    validate.add_argument('--env', action='store_true', help='Also run environment preflight checks (binary, credentials, platform)')
    validate.add_argument('--opencode', default='opencode', help='Path or name of opencode executable for --env checks')
    validate.add_argument('--state-dir', help='Optional state directory to inspect with --env')
    validate.add_argument('--allow-internal-calls', action='store_true', help="Validate with internal calls enabled")
    validate.add_argument('--json', action='store_true', help='Emit machine-readable JSON output')

    config = commands.add_parser('config', help='Inspect configuration')
    inspection = config.add_subparsers(dest='inspection', required=True)
    show = inspection.add_parser('show')
    show.add_argument('path')
    show.add_argument('--effective', action='store_true', required=True, help='Expand application and SDK defaults')
    upgrade = commands.add_parser('upgrade-service-store', help='Explicitly upgrade a stopped host service sidecar')
    upgrade.add_argument('--state-dir', required=True)
    upgrade.add_argument('--from-version', type=int, choices=(2, 3), required=True)
    upgrade.add_argument('--json', action='store_true', help='Emit machine-readable JSON diagnostics on failure')
    agent_upgrade = commands.add_parser('upgrade-agent-store', help='Explicitly upgrade a stopped host agent control store')
    agent_upgrade_target = agent_upgrade.add_mutually_exclusive_group(required=True)
    agent_upgrade_target.add_argument('--state-dir')
    agent_upgrade_target.add_argument('--control-file', help='Path to a control.sqlite3 file')
    agent_upgrade.add_argument('--from-version', type=int, choices=(1,), default=1)
    agent_upgrade.add_argument('--detached', action='store_true', help='Explicitly upgrade an offline standalone control file outside any managed state directory')
    agent_upgrade.add_argument('--json', action='store_true', help='Emit machine-readable JSON diagnostics on failure')
    state_upgrade = commands.add_parser('upgrade-state-dir', help='Explicitly upgrade all supported stores in a stopped host state directory')
    state_upgrade.add_argument('--state-dir', required=True)
    state_upgrade.add_argument('--json', action='store_true', help='Emit machine-readable JSON diagnostics on failure')
    dependency_upgrade = commands.add_parser('upgrade-dependency-store', help='Explicitly upgrade a stopped host dependency sidecar')
    dependency_upgrade.add_argument('--state-dir', required=True)
    dependency_upgrade.add_argument('--from-version', type=int, choices=(1,), required=True)
    dependency_upgrade.add_argument('--json', action='store_true', help='Emit machine-readable JSON diagnostics on failure')
    dependency_inspect = commands.add_parser('inspect-dependency-store', help='Read dependency upgrade state without starting a host',
        description='Inspect one read-only snapshot; schema initialization and selected consistency checks do not establish comprehensive health or prove the host is stopped.')
    dependency_inspect.add_argument('--state-dir', required=True)
    dependency_inspect.add_argument('--json', action='store_true', help='Emit machine-readable JSON diagnostics on failure')
    serve = commands.add_parser('serve', help='Run a foreground local Agent host')
    serve.add_argument('path')
    serve.add_argument('--state-dir', required=True)
    serve.add_argument('--opencode', default='opencode')
    serve.add_argument('--provider-config', help='Host-only provider JSON file')
    serve.add_argument('--host-tools-revision', help='Immutable host revision for native grants and model variants')
    serve.add_argument('--unavailable-model', action='append', default=[], help='Locally unavailable provider/model; repeat as needed')
    serve.add_argument('--shared-root', action='append', default=[],
                       help='Host-owned read-only input directory; repeat to admit more roots')
    serve.add_argument('--workspace-root', action='append', default=[],
                       help='Host-granted writable workspace root; repeat to admit more roots')
    serve.add_argument('--workspace-registry',
                       help='Existing protected 0700 ownership registry shared by all hosts of writable roots')
    serve.add_argument('--allow-internal-calls', action='store_true',
                       help="Inject '*' into every role's access.invoke and access.send")
    for name in ('status', 'stop', 'resume'):
        command = commands.add_parser(name)
        command.add_argument('--state-dir', required=True)
        target = command.add_mutually_exclusive_group(required=name == 'resume')
        target.add_argument('--agent')
        target.add_argument('--triggers', action='store_true', help='Control automatic trigger admission')
        if name == 'status':
            target.add_argument('--invocation-id', help='Inspect one invocation status')
        if name == 'stop':
            command.add_argument('--mode', choices=('drain', 'cancel'), default='drain')
            command.add_argument('--timeout', type=float, default=10)
    cancel_cmd = commands.add_parser('cancel', help='Request cancellation of an invocation in a foreground host')
    cancel_cmd.add_argument('--state-dir', required=True)
    cancel_cmd.add_argument('--invocation-id', required=True)
    invocations = commands.add_parser('invocations', help='List invocation status in a foreground host')
    invocations.add_argument('--state-dir', required=True)
    invocations.add_argument('--agent')
    invocations.add_argument('--run-id')
    invocations.add_argument('--after')
    invocations.add_argument('--limit', type=int, default=50)
    for name in ('permissions-status', 'revoke-permissions', 'restore-permissions'):
        command = commands.add_parser(name)
        command.add_argument('--state-dir', required=True)
        command.add_argument('--agent', required=True)
        if name != 'permissions-status':
            command.add_argument('--request-id', required=True)
        if name == 'revoke-permissions':
            command.add_argument('--reason')
    args = parser.parse_args(argv)
    try:
        if args.command == 'run':
            return _execute_run(args)
        if args.command == 'doctor':
            return _execute_doctor(args)
        if args.command == 'upgrade-service-store':
            from .services import upgrade_service_store
            print(json.dumps(upgrade_service_store(args.state_dir, from_version=args.from_version)))
            return 0
        if args.command == 'upgrade-agent-store':
            from .store import upgrade_agent_store
            if args.detached and args.control_file is None:
                raise ValueError('--detached requires --control-file')
            target_path = args.control_file if args.control_file is not None else args.state_dir
            print(json.dumps(upgrade_agent_store(
                target_path,
                from_version=args.from_version,
                allow_detached_file=args.detached,
            )))
            return 0
        if args.command == 'upgrade-state-dir':
            from .state_inspection import upgrade_agent_state_dir
            print(json.dumps(upgrade_agent_state_dir(args.state_dir), ensure_ascii=False))
            return 0
        if args.command == 'upgrade-dependency-store':
            from .dependency_delivery import upgrade_dependency_store
            print(json.dumps(upgrade_dependency_store(args.state_dir, from_version=args.from_version)))
            return 0
        if args.command == 'inspect-dependency-store':
            from .dependency_delivery import DependencyDeliveryError
            try:
                value = _inspect_dependency_store(args.state_dir)
            except DependencyDeliveryError as exc:
                if getattr(args, 'json', False):
                    code, msg, help_text, details = classify_cli_error(exc)
                    _emit_run_error(args, code=code, message=msg, help_text=help_text, details=details)
                else:
                    print(f'DependencyDeliveryError: {exc}', file=sys.stderr)
                return 2
            print(json.dumps(value))
            return 0
        if args.command in ('validate', 'config', 'serve'):
            spec = ApplicationSpec.from_yaml(args.path)
            if getattr(args, 'allow_internal_calls', False):
                spec = spec.with_internal_calls()
            if args.command == 'validate':
                diagnostics = run_preflight(
                    spec,
                    state_dir=args.state_dir,
                    base_dir=Path(args.path).absolute().parent,
                    opencode_binary=args.opencode,
                    check_env=args.env,
                    check_state_dir=bool(args.env and args.state_dir),
                )
                if any(item.severity == 'error' for item in diagnostics):
                    raise PreflightError(diagnostics)
                value = spec.to_dict()
                if getattr(args, 'json', False):
                    print(json.dumps({"ok": True, "schema_version": value["schema_version"], "agents": len(value["agents"]), "diagnostics": [item.to_dict() for item in diagnostics]}, ensure_ascii=False))
                else:
                    suffix = " Environment preflight passed." if args.env else " Runtime support is checked at invocation."
                    print(f"Valid schema {value['schema_version']}; {len(value['agents'])} agents.{suffix}")
                return 0
            if args.command == 'config':
                print(json.dumps(spec.to_dict(), ensure_ascii=False, indent=2))
                return 0
            from .host import AgentServer
            from .opencode import OpenCodeAdapter
            provider_config = None
            if args.provider_config:
                fd = os.open(args.provider_config, os.O_RDONLY | getattr(os, 'O_NOFOLLOW', 0))
                with os.fdopen(fd, 'r', encoding='utf-8') as stream:
                    info = os.fstat(stream.fileno())
                    if not stat.S_ISREG(info.st_mode) or (os.name != 'nt' and
                            (info.st_uid != os.getuid() or info.st_mode & 0o077)):
                        raise PermissionError('provider configuration must be owner-only')
                    provider_config = json.load(stream)
                if type(provider_config) is not dict:
                    raise ValueError('provider configuration must be a JSON object')
            def create_server():
                return AgentServer(spec, state_dir=args.state_dir,
                    base_dir=Path(args.path).absolute().parent,
                    shared_roots=args.shared_root,
                    workspace_roots=args.workspace_root, workspace_registry=args.workspace_registry,
                    adapter=OpenCodeAdapter(args.opencode, provider_config, host_tools_revision=args.host_tools_revision,
                                            unavailable_models=args.unavailable_model))
            _serve_with_signals(create_server)
            return 0
        from .host import AgentClient
        client = AgentClient(args.state_dir)
        if args.command == 'status':
            if args.triggers:
                value = client.triggers_status()
            elif args.invocation_id is not None:
                value = client.status(invocation_id=args.invocation_id)
            else:
                value = client.status(agent=args.agent)
        elif args.command == 'cancel':
            value = client.cancel(args.invocation_id)
        elif args.command == 'invocations':
            value = client.list_invocations(agent=args.agent, run_id=args.run_id, after=args.after, limit=args.limit)
        elif args.command == 'stop':
            value = (client.pause_triggers() if args.triggers else
                     client.stop(agent=args.agent, mode=args.mode, timeout=args.timeout))
        elif args.command == 'permissions-status':
            value = client.permissions_status(args.agent)
        elif args.command == 'revoke-permissions':
            value = client.revoke_permissions(args.agent, request_id=args.request_id, reason=args.reason)
        elif args.command == 'restore-permissions':
            value = client.restore_permissions(args.agent, request_id=args.request_id)
        else:
            value = client.resume_triggers() if args.triggers else client.resume(args.agent)
        print(json.dumps(value, ensure_ascii=False))
        return 0
    except PreflightError as exc:
        if getattr(args, 'json', False):
            code, msg, help_text, details = classify_cli_error(exc)
            _emit_run_error(args, code=code, message=msg, help_text=help_text, details=details)
        else:
            print(str(exc), file=sys.stderr)
        return 2
    except AgentConfigurationError as exc:
        if getattr(args, 'json', False):
            code, msg, help_text, details = classify_cli_error(exc)
            _emit_run_error(args, code=code, message=msg, help_text=help_text, details=details)
        elif args.command in ('validate', 'config', 'run', 'doctor'):
            print(str(exc), file=sys.stderr)
        else:
            print(type(exc).__name__, file=sys.stderr)
        return 2
    except (OSError, ValueError, RuntimeError, sqlite3.Error) as exc:
        # Never expose host configuration or provider credential values.
        if getattr(args, 'json', False):
            code, msg, help_text, details = classify_cli_error(exc)
            _emit_run_error(args, code=code, message=msg, help_text=help_text, details=details)
        else:
            print(type(exc).__name__, file=sys.stderr)
        return 2


if __name__ == '__main__':
    raise SystemExit(main())
