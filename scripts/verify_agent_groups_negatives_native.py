#!/usr/bin/env python3
"""Native G06 supplementary negatives with reviewed supervised launch ownership.

Run with the explicitly selected candidate installed Python outside the source tree. Uses actual
OpenCode calls. Private Agent store/kernel/budget access below is read-only
evidence capture, not a substitute for the public AgentApp submission and
model tool path. The run records installed path/version provenance; wheel/source
parity remains a separate build-preflight fact.
"""
import argparse
from contextlib import contextmanager
import zipfile
import importlib
import importlib.metadata
import importlib.util
import json
import math
import os
from pathlib import Path
import re
import select
import shutil
import subprocess
import sys
import threading
import time
import traceback
from datetime import datetime, timezone

CANDIDATE_LABEL = CANDIDATE_ROOT = FROZEN_VERIFIER = INSTALL_ROOT = WHEEL = EXPECTED_VERSION = None
BOUNDARY_REPORT = None
# Retain the Popen object before its constructor can create a supervisor.
# Entries without confirmed supervision remain available for reconciliation.
_SUPERVISOR_OWNERS = []
_PROVIDER_TRACKER = None
_CASE_TIMEOUTS = {'ambiguous_reference': 650, 'missing_reference': 350,
                  'group_required_output': 650}


@contextmanager
def verifier_provider_hook(opencode_module):
    """Install only within this verifier worker and always restore the class."""
    global _PROVIDER_TRACKER
    if _PROVIDER_TRACKER is not None:
        raise RuntimeError('provider observer already installed')
    spec = importlib.util.spec_from_file_location('g06_proxy_observer',
                                                  Path(__file__).with_name('g06_proxy_observer.py'))
    helper = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(helper)
    tracker = helper.InvocationObservations()
    original = opencode_module.MeteredProxy
    observed = helper.instrumented_proxy(original)
    opencode_module.MeteredProxy = observed
    _PROVIDER_TRACKER = tracker
    try:
        yield tracker
    finally:
        _PROVIDER_TRACKER = None
        if opencode_module.MeteredProxy is not observed:
            raise RuntimeError('provider observer class ownership changed')
        opencode_module.MeteredProxy = original


def _require_supervised_worker():
    _verify_launch_authority()


def _verify_launch_authority(*, preserve_for_exec=False):
    """Check inherited live pins and the supervisor/controller parent chain.

    This is a trusted same-user launch contract, not hostile-host protection or
    proof of later cleanup. Unknown, closed, replaced or reparented pins fail.
    """
    try:
        values = [os.environ[name] for name in ('G06_SUPERVISOR_FD', 'G06_CONTROLLER_FD')]
        if any(not value.isascii() or not value.isdecimal() or len(value) > 10 for value in values):
            raise ValueError('invalid descriptor')
        supervisor_fd, controller_fd = map(int, values)
        if min(supervisor_fd, controller_fd) < 3 or supervisor_fd == controller_fd:
            raise ValueError('invalid descriptor')
        def pinned_pid(fd):
            lines = Path('/proc/self/fdinfo', str(fd)).read_text().splitlines()
            entries = [line.split(':', 1)[1].strip() for line in lines if line.startswith('Pid:')]
            if len(entries) != 1 or not entries[0].isdigit():
                raise ValueError('invalid pidfd')
            pid = int(entries[0])
            poller = select.poll()
            poller.register(fd, select.POLLIN | select.POLLHUP | select.POLLERR)
            if pid <= 0 or poller.poll(0):
                raise ValueError('dead pidfd')
            return pid
        supervisor_pid = pinned_pid(supervisor_fd)
        controller_pid = pinned_pid(controller_fd)
        if supervisor_pid != os.getppid():
            raise ValueError('supervisor is not parent')
        lines = Path('/proc', str(supervisor_pid), 'status').read_text().splitlines()
        parents = [line.split(':', 1)[1].strip() for line in lines if line.startswith('PPid:')]
        if (len(parents) != 1 or not parents[0].isdigit() or int(parents[0]) != controller_pid or
                pinned_pid(supervisor_fd) != supervisor_pid or pinned_pid(controller_fd) != controller_pid or
                os.getppid() != supervisor_pid):
            raise ValueError('authority chain changed')
        if preserve_for_exec:
            os.set_inheritable(supervisor_fd, True)
            os.set_inheritable(controller_fd, True)
        return supervisor_pid, controller_pid
    except (KeyError, OSError, ValueError, OverflowError):
        raise RuntimeError('worker supervision authority is unavailable') from None

def verify_candidate():
    # Compare selected_candidate source and install with retained selected_candidate wheel
    # before loading provider resources. These mutable paths do not prove provenance.
    if (sys.flags.isolated != 1 or Path(sys.executable).absolute() != INSTALL_ROOT / 'bin/python'
            or Path(sys.prefix).resolve() != INSTALL_ROOT.resolve()
            or Path(sys.exec_prefix).resolve() != INSTALL_ROOT.resolve()):
        raise RuntimeError('candidate isolated interpreter mismatch')
    if importlib.metadata.version('dispatcher-sdk') != EXPECTED_VERSION:
        raise RuntimeError('candidate distribution version mismatch')
    distribution = importlib.metadata.distribution('dispatcher-sdk')
    install = Path(distribution.locate_file('')).resolve()
    if not install.is_relative_to(INSTALL_ROOT.resolve()):
        raise RuntimeError('candidate distribution root mismatch')
    installed = install / 'dispatcher_sdk'
    source = CANDIDATE_ROOT / 'source/src/dispatcher_sdk'
    def tree(root):
        return {f.relative_to(root).as_posix(): f.read_bytes() for f in root.rglob('*')
                if f.is_file() and '__pycache__' not in f.parts and f.suffix != '.pyc'}
    def wheel_product(path):
        with zipfile.ZipFile(path) as archive:
            names = [n for n in archive.namelist() if n.startswith('dispatcher_sdk/') and not n.endswith('/')]
            if len(names) != len(set(names)):
                raise RuntimeError('duplicate wheel members')
            return {n[len('dispatcher_sdk/'):]: archive.read(n) for n in names}
    wheel = wheel_product(WHEEL)
    if not wheel or tree(source) != wheel or tree(installed) != wheel:
        raise RuntimeError('candidate product parity mismatch')
    found = importlib.util.find_spec('dispatcher_sdk')
    if found is None or Path(found.origin).resolve() != (installed / '__init__.py').resolve():
        raise RuntimeError('candidate import resolution mismatch')
    # Load the modules the helper will use only after direct product parity,
    # then verify every loaded SDK module origin before the helper or resources.
    importlib.import_module('dispatcher_sdk.agents')
    importlib.import_module('dispatcher_sdk.agents.opencode')
    for name, module in tuple(sys.modules.items()):
        if name == 'dispatcher_sdk' or name.startswith('dispatcher_sdk.'):
            origin = getattr(module, '__file__', None)
            if not origin or not Path(origin).resolve().is_relative_to(installed.resolve()):
                raise RuntimeError('candidate loaded module origin mismatch')
    return {'comparison_wheel': str(WHEEL), 'product_file_count': len(wheel), 'product_parity': True,
            'distribution_root': str(install)}

_HEX_ID = re.compile(r'[0-9a-f]{32}')
_RUN_ID = re.compile(r'agent-run:[0-9a-f]{32}')

def now():
    return datetime.now(timezone.utc).isoformat()

def write(path, obj):
    temporary = path.with_suffix('.tmp')
    temporary.write_text(json.dumps(obj, indent=2, ensure_ascii=False) + '\n', encoding='utf-8')
    os.replace(temporary, path)

def error_category(exc):
    # All emitted categories are fixed strings, never arbitrary class names.
    name = type(exc).__name__
    allowed = {'AgentExecutionError', 'BudgetError', '_ContextCloseError',
               'KeyboardInterrupt', 'SystemExit', 'TimeoutError', 'RuntimeError',
               'ValueError', 'KeyError', 'OSError', 'CaseFailure'}
    return name if name in allowed else 'other_exception'

def safe_exception(exc, seen=None):
    # Only fixed SDK text is safe to disclose; arbitrary messages can carry secrets.
    allowed = {'native launch authority ended',
               'native launch requires original performing runtime effect',
               'native receipt directory must be owner-only',
               'native cleanup ownership differs',
               'host state directory must be private to its owner',
               'host descriptor must be private to its owner'}
    seen = set() if seen is None else seen
    if id(exc) in seen or len(seen) >= 8:
        return {'type': error_category(exc), 'chain_truncated': True}
    seen.add(id(exc))
    result = {'type': error_category(exc), 'frames': [
        {'file': '<redacted>', 'line': frame.lineno, 'function': '<redacted>'}
        for frame in traceback.extract_tb(exc.__traceback__)]}
    if len(exc.args) == 1 and type(exc.args[0]) is str and exc.args[0] in allowed:
        result['message'] = exc.args[0]
    else:
        result['message'] = '<redacted>'
    if isinstance(exc, CaseFailure):
        result['primary_exception'] = exc.primary
        result['shutdown_exception'] = exc.shutdown
        result['diagnostic_write_failed'] = exc.diagnostic_write_failed
    diagnostic = getattr(exc, 'supervisor_diagnostic', None)
    if type(diagnostic) is dict:
        pid = diagnostic.get('supervisor_pid')
        result['supervisor_diagnostic'] = {
            'supervisor_pid': pid if type(pid) is int and pid > 0 else None,
            'cleanup_confirmed': diagnostic.get('cleanup_confirmed') is True,
            'root_exit': diagnostic.get('root_exit') if type(diagnostic.get('root_exit')) is int else None,
        }
    if getattr(exc, 'supervisor_fd_cleanup_unknown', False) is True:
        result['controller_fd_cleanup'] = 'unknown'
    secondary = getattr(exc, 'supervisor_secondary_errors', ())
    if type(secondary) is tuple:
        result['supervisor_secondary_errors'] = [safe_exception(item, seen) for item in secondary[:8]
                                                  if isinstance(item, BaseException)]
    containment = getattr(exc, 'supervisor_containment_errors', ())
    if type(containment) is tuple:
        result['supervisor_containment_error_types'] = [error_category(item) for item in containment[:8]
                                                        if isinstance(item, BaseException)]
    if type(exc).__name__ == '_ContextCloseError':
        for attr in ('body_error', 'close_error', 'previous_cause'):
            value = getattr(exc, attr, None)
            if isinstance(value, BaseException):
                result[attr] = safe_exception(value, seen)
    if exc.__cause__ is not None:
        result['cause'] = safe_exception(exc.__cause__, seen)
    elif exc.__context__ is not None and not exc.__suppress_context__:
        result['context'] = safe_exception(exc.__context__, seen)
    return result

def safe_id(value):
    return value if isinstance(value, str) and _HEX_ID.fullmatch(value) else None

def safe_scope_id(value):
    # AgentRun and problem identities carry the SDK-owned agent-run prefix.
    # Keep the exact value only for this fixed, generated identity grammar.
    if isinstance(value, str) and (_HEX_ID.fullmatch(value) or _RUN_ID.fullmatch(value)):
        return value
    return None

def safe_number(value):
    if type(value) is int:
        return value
    if type(value) is float and math.isfinite(value):
        return value
    return None

def budget_record(value):
    if not isinstance(value, dict):
        return None
    allowed = {'run_id', 'owner', 'unit', 'allowance', 'deadline', 'spent', 'reserved',
               'unknown_count', 'admission_blocked', 'available'}
    result = {}
    for key in allowed:
        item = value.get(key)
        if key in {'run_id'}:
            result[key] = safe_scope_id(item)
        elif key == 'owner':
            result[key] = item if item == 'agents' or (isinstance(item, str)
                and re.fullmatch(r'invocation:[0-9a-f]{32}', item)) else None
        elif key == 'unit':
            result[key] = item if item in {'agent_calls', 'model_turns'} else None
        elif key == 'admission_blocked':
            result[key] = item if type(item) is bool else None
        elif key in value:
            result[key] = safe_number(item)
    return result

def usage_record(usage):
    if not isinstance(usage, dict):
        return None
    return {unit: budget_record(value) for unit, value in usage.items()
            if unit in {'agent_calls', 'model_turns'}}

def acceptance_usage(invocation):
    try:
        return usage_record(invocation.run.usage)
    except Exception as exc:
        # The declared frozen budget and root deadline remain recorded below;
        # an unavailable ledger snapshot is explicit and cannot count as proof.
        return {'unavailable_exception_type': error_category(exc)}

def remember_case_facts(observed, directory, facts):
    observed.case_facts = facts
    try:
        write(directory / 'case-before-close.json', facts)
    except Exception:
        observed.evidence_failed = True

def positive_model_turns(usage):
    item = usage.get('model_turns') if isinstance(usage, dict) else None
    return isinstance(item, dict) and type(item.get('spent')) is int and item['spent'] > 0


def provider_response_evidence():
    """Fail closed when per-operation response observation is unavailable.

    The model-turn ledger is charged before the upstream request and includes
    descendants. Neither it nor adapter entry proves a provider response for a
    particular invocation, lease, and native operation.
    """
    return {'available': False, 'all_entered_operations_have_model_response': False,
            'reason': 'per_operation_provider_response_observer_unavailable'}


def finalize_provider_response(observed, facts):
    """Reconcile only after app shutdown with native_evidence's checked receipts."""
    if observed.provider_tracker is None:
        return provider_response_evidence()
    try:
        return observed.provider_tracker.snapshot(facts.get('native'))
    except Exception:
        observed.evidence_failed = True
        return provider_response_evidence()


def budget_evidence(app, invocation, rows, *, accepted_usage, declared_budget):
    """Capture declared limits and read-only SDK ledger snapshots."""
    root = app.store.get(invocation.invocation_id)
    root_budget = root.get('config', {}).get('budget', {})
    original = {key: safe_number(root_budget.get(key))
                for key in ('seconds', 'agent_calls', 'model_turns')}
    original['root_deadline'] = safe_number(root.get('deadline'))
    original['root_created'] = safe_number(root.get('created'))
    final_run_usage = acceptance_usage(invocation)
    invocation_ledgers = {}
    for row in rows:
        identity = safe_id(row.get('invocation_id'))
        if identity is None:
            continue
        row_budget = row.get('config', {}).get('budget', {})
        facts = {'frozen_config': {key: safe_number(row_budget.get(key))
                                   for key in ('seconds', 'agent_calls', 'model_turns')},
                 'created': safe_number(row.get('created')),
                 'deadline': safe_number(row.get('deadline'))}
        for unit in ('agent_calls', 'model_turns'):
            try:
                item = app.budget.inspect(row['run_id'], 'invocation:' + row['invocation_id'], unit)
            except Exception as exc:
                # A scheduler-rejected child may never get a per-invocation ledger.
                facts[unit] = {'available': False, 'exception_type': error_category(exc)}
            else:
                facts[unit] = budget_record(item)
        invocation_ledgers[identity] = facts
    units = ('agent_calls', 'model_turns')
    def valid_record(item, unit, owner):
        return (isinstance(item, dict) and item.get('run_id') == invocation.run.run_id
                and item.get('owner') == owner and item.get('unit') == unit
                and type(item.get('allowance')) is int and item['allowance'] >= 0
                and safe_number(item.get('deadline')) is not None)
    def valid_run(snapshot):
        return (isinstance(snapshot, dict) and set(snapshot) == set(units)
                and all(valid_record(snapshot.get(unit), unit, 'agents') for unit in units))
    stable_limits = bool(valid_run(accepted_usage) and valid_run(final_run_usage) and all(
        accepted_usage[unit]['allowance'] == final_run_usage[unit]['allowance']
        and accepted_usage[unit]['deadline'] == final_run_usage[unit]['deadline'] for unit in units))
    root_valid = (safe_number(original['root_deadline']) is not None
                  and safe_number(original['root_created']) is not None
                  and type(original['seconds']) in (int, float) and original['seconds'] > 0
                  and all(type(original[u]) is int and original[u] >= 0 for u in units))
    root_deadline_matches = bool(root_valid and
        original['root_deadline'] == original['root_created'] + original['seconds'])
    declared_matches = all(original.get(k) == declared_budget.get(k)
                           and type(original.get(k)) is type(declared_budget.get(k))
                           for k in ('seconds', 'agent_calls', 'model_turns'))
    run_limits_match_frozen = bool(root_deadline_matches and declared_matches and valid_run(final_run_usage) and all(
        final_run_usage[u]['allowance'] == original[u]
        and final_run_usage[u]['deadline'] == original['root_deadline'] for u in units))
    has_model_turns = bool(valid_run(final_run_usage) and positive_model_turns(final_run_usage))
    final_usage_settled = bool(valid_run(final_run_usage) and all(
        final_run_usage[u].get('unknown_count') == 0
        and final_run_usage[u].get('admission_blocked') is False
        and final_run_usage[u].get('reserved') == 0
        and type(final_run_usage[u].get('spent')) is int
        and 0 <= final_run_usage[u]['spent'] <= final_run_usage[u]['allowance'] for u in units))
    def valid_deadline(row):
        created = safe_number(row.get('created'))
        deadline = safe_number(row.get('deadline'))
        seconds = safe_number(row.get('config', {}).get('budget', {}).get('seconds'))
        return (created is not None and deadline is not None and seconds is not None and seconds > 0
                and deadline <= root['deadline'] and deadline <= created + seconds)
    deadlines_within_root = bool(root_deadline_matches and rows and all(valid_deadline(row) for row in rows))
    invocation_limits_match_frozen_config = bool(rows)
    for row in rows:
        identity = safe_id(row.get('invocation_id'))
        recorded = invocation_ledgers.get(identity, {})
        row_config_budget = row.get('config', {}).get('budget', {})
        if identity is None or row.get('run_id') != invocation.run.run_id:
            invocation_limits_match_frozen_config = False
        for unit in units:
            ledger = recorded.get(unit, {})
            if ledger.get('available') is False:
                if row.get('command') is not None or ledger.get('exception_type') != 'BudgetError':
                    invocation_limits_match_frozen_config = False
                continue
            if (not valid_record(ledger, unit, 'invocation:' + str(identity))
                    or type(row_config_budget.get(unit)) is not int
                    or ledger['allowance'] != row_config_budget[unit]
                    or safe_number(row.get('deadline')) is None
                    or ledger['deadline'] != row['deadline']):
                invocation_limits_match_frozen_config = False
    return {'source': 'read-only AgentApp snapshot and budget inspect API',
            'declared_root_budget': declared_budget,
            'observed_root_budget_and_deadline': original,
            'declared_root_budget_matches': declared_matches,
            'root_deadline_matches_created_and_seconds': root_deadline_matches,
            'usage_after_public_root_accept_return': accepted_usage,
            'final_run_usage_and_limits': final_run_usage,
            'final_invocation_subtree_usage_and_limits': invocation_ledgers,
            'run_limits_unchanged_since_acceptance_observation': stable_limits,
            'run_limits_match_frozen_root_budget': run_limits_match_frozen,
            'final_run_usage_is_settled_within_limits': final_usage_settled,
            'run_ledger_positive_model_turns': has_model_turns,
            'per_invocation_limits_match_frozen_config': invocation_limits_match_frozen_config,
            'all_invocation_deadlines_at_or_before_root_deadline': deadlines_within_root,
            'note': ('Acceptance usage is an observation after submission, not a guaranteed zero-use baseline. '
                     'Invocation ledgers include descendant charges; positive spend does not prove a direct turn by that invocation.')}

def subtree_ledgers_have_positive_model_turns(budget, identities):
    """Require positive inclusive-subtree spend, not attribution to each invocation."""
    ledgers = budget.get('final_invocation_subtree_usage_and_limits', {})
    return bool(identities and len(set(identities)) == len(identities) and all(
        safe_id(identity) is not None and positive_model_turns(ledgers.get(identity, {}))
        for identity in identities))

def row_fact(row):
    result = row.get('result') or {}
    value = result.get('value') or {}
    failure = value.get('failure') or {}
    code = failure.get('code')
    names = failure.get('names')
    metadata = value.get('metadata') if isinstance(value.get('metadata'), dict) else {}
    opencode_version = metadata.get('opencode_version')
    return {key: (safe_scope_id(row.get(key)) if key in {'run_id', 'problem_id'} else safe_id(row.get(key))) for key in
            ('invocation_id', 'run_id', 'problem_id', 'root_invocation_id', 'parent_invocation_id')} | {
            'round': row.get('round') if type(row.get('round')) is int else None,
            'agent': row.get('agent') if row.get('agent') in {'coder', 'consumer', 'producer', 'planner', 'member'} else None,
            'state': row.get('state') if row.get('state') in {'pending', 'running', 'succeeded', 'failed', 'cancelled', 'recovery_required'} else None,
            'session_present': bool(row.get('session_id')),
            'opencode_version': opencode_version if isinstance(opencode_version, str) and re.fullmatch(r'[A-Za-z0-9._+-]{1,80}', opencode_version) else None,
            'created': safe_number(row.get('created')),
            'deadline': safe_number(row.get('deadline')),
            'command_absent': row.get('command') is None,
            'failure_code': code if code in {'ambiguous', 'missing_input', 'required_output_missing'} else None,
            'failure_names': ['answer'] if isinstance(names, list) and 'answer' in names else []}

class CaseFailure(Exception):
    def __init__(self, primary, shutdown, diagnostic_write_failed):
        super().__init__('case failed')
        self.primary = primary
        self.shutdown = shutdown
        self.diagnostic_write_failed = diagnostic_write_failed

def run_failed(invocation, agents, timeout, directory, observed):
    # AgentRun.wait raises this concrete exception on any non-success terminal
    # state; it is defined in application, not exported by agents.__init__.
    from dispatcher_sdk.agents.application import AgentExecutionError
    try:
        invocation.run.wait(timeout)
    except AgentExecutionError as exc:
        return {'type': error_category(exc), 'state': exc.snapshot.get('state') if exc.snapshot.get('state') in {'failed', 'cancelled', 'recovery_required'} else None,
                'exception': safe_exception(exc)}
    except Exception as exc:
        # Save the state while the app is still open; never replace the error.
        try:
            partial = {'exception': safe_exception(exc),
                       'adapter_entries': [safe_id(x) for x in observed.entries],
                       'adapter_exceptions': list(observed.exceptions)}
            try:
                partial['rows'] = [row_fact(r) for r in invocation.app.store.run_rows(invocation.run.run_id)]
            except Exception as snapshot_exc:
                partial['rows_exception'] = safe_exception(snapshot_exc)
            write(directory / 'unexpected-wait-error.json', partial)
        except Exception:
            pass
        raise
    return {'type': None, 'state': 'succeeded'}

def native_evidence(app, rows, entries):
    """Read-only identity and cleanup checks for every entered native invocation."""
    by_id = {r['invocation_id']: r for r in rows}
    facts = {'operations': [], 'all_valid': False, 'error': None}
    try:
        if (not entries or len(by_id) != len(rows) or len(set(entries)) != len(entries)
                or not set(entries) <= set(by_id)):
            return facts
        helper_spec = importlib.util.spec_from_file_location('selected_candidate_native_receipts', CANDIDATE_ROOT / 'source/scripts/verify_agent_commit_faults.py')
        helper = importlib.util.module_from_spec(helper_spec)
        helper_spec.loader.exec_module(helper)
        seen = set()
        identity_fields = ('invocation_id', 'deadline', 'execution_id', 'lease_id',
                           'attempt', 'fence', 'effect_id', 'operation_id')
        def captured(op):
            if not isinstance(op, dict):
                return None
            receipt = op.get('receipt')
            return {'operation': {key: op.get(key) for key in (*identity_fields, 'state')},
                    'receipt': ({key: receipt.get(key) for key in (*identity_fields, 'tree_cleanup')}
                                if isinstance(receipt, dict) else None)}
        for invocation_id, row in by_id.items():
            ops = helper.operations(app, invocation_id)
            if not isinstance(ops, list):
                return facts
            if invocation_id not in entries:
                facts['operations'].append({'invocation_id': invocation_id, 'entered': False,
                                            'count': len(ops), 'operations': [captured(o) for o in ops],
                                            'valid': not ops})
                continue
            effect = helper.effect_facts(app, invocation_id)
            kernel = helper.kernel_facts(app, 'agent:' + invocation_id)
            op = ops[0] if len(ops) == 1 and isinstance(ops[0], dict) else {}
            op_id = op.get('operation_id')
            command = row.get('command')
            valid = (type(op_id) is str and bool(op_id) and op_id not in seen and
                effect is not None and kernel is not None and
                isinstance(command, dict) and command.get('execution_id') == 'agent:' + invocation_id and
                safe_number(row.get('deadline')) is not None and
                safe_number(command.get('deadline_at')) is not None and
                command['deadline_at'] == row['deadline'] and
                effect.get('state') == 'committed' and
                effect.get('effect_id') == 'runtime:' + invocation_id and
                effect.get('execution_id') == 'agent:' + invocation_id and
                type(effect.get('lease_id')) is str and bool(effect['lease_id']) and
                type(effect.get('attempt')) is int and effect['attempt'] > 0 and
                type(effect.get('fence')) is int and effect['fence'] > 0 and
                all(effect.get(k) == kernel.get(k) for k in ('execution_id', 'attempt', 'fence')) and
                helper.exact_cleaned(op, effect, invocation_id, row['deadline']))
            facts['operations'].append({'invocation_id': invocation_id, 'entered': True,
                'operation_id': op_id, 'count': len(ops), 'operations': [captured(o) for o in ops],
                'command_execution_id': command.get('execution_id') if isinstance(command, dict) else None,
                'command_deadline_at': command.get('deadline_at') if isinstance(command, dict) else None,
                'effect': effect, 'kernel': kernel, 'valid': bool(valid)})
            if type(op_id) is str:
                seen.add(op_id)
        facts['all_valid'] = bool(len(facts['operations']) == len(rows) and
                                  all(x['valid'] for x in facts['operations']))
    except Exception as exc:
        facts['error'] = safe_exception(exc)
    return facts

def inspect_absence(app, row, entries):
    from dispatcher_sdk.execution_kernel import ExecutionNotFoundError
    execution_id = 'agent:' + row['invocation_id']
    try:
        app.runtime.kernel.get(execution_id)
    except ExecutionNotFoundError:
        no_execution = True
    else:
        no_execution = False
    try:
        app.runtime.kernel.get_effect('runtime:' + row['invocation_id'])
    except KeyError:
        no_effect = True
    else:
        no_effect = False
    return {'command_absent': row.get('command') is None, 'execution_absent': no_execution,
            'runtime_effect_absent': no_effect,
            'adapter_entry_absent': row['invocation_id'] not in entries}

class ObservedAdapter:
    def __init__(self, adapter):
        self.adapter = adapter
        self.provider_tracker = _PROVIDER_TRACKER
        self.entries = []
        self.exceptions = []
        self.evidence_failed = False
        self.case_facts = None
        self.finalize_observer = None
        self.observer_after_shutdown = None
        self.observer_finalization_error = None
        self.observer_primary_error = None
        self.observer_failure_evidence_error = None
        self.lock = threading.Lock()
    def capabilities(self):
        return self.adapter.capabilities()
    def execute(self, request, context):
        with self.lock:
            self.entries.append(request.invocation_id)
        wrapped = (self.provider_tracker.enter(request.invocation_id, context)
                   if self.provider_tracker is not None else context)
        try:
            return self.adapter.execute(request, wrapped)
        except Exception as exc:
            # Recording is best-effort and may never replace the runtime error.
            try:
                detail = {'invocation_id': safe_id(request.invocation_id),
                          'exception': safe_exception(exc)}
                with self.lock:
                    self.exceptions.append(detail)
            except Exception:
                self.evidence_failed = True
            raise
        finally:
            if self.provider_tracker is not None:
                self.provider_tracker.leave()

def observer(app, events, directory):
    original = app.coordination.tool
    lock = threading.Lock()
    sequence = [0]
    # Recording never waits for the observer lock or performs I/O on a product
    # tool thread. Any ordinary recording fault makes the case fail closed.
    evidence = {'write_failures': [], 'recording_failed': False}
    def record(fn):
        try:
            if not lock.acquire(blocking=False):
                evidence['recording_failed'] = True
                return
            try:
                fn()
            finally:
                lock.release()
        except Exception:
            evidence['recording_failed'] = True
    def observed(caller, name, arguments):
        holder = []
        def started():
            allowed_requests = {'open-ambiguity', 'child-ambiguity', 'close-ambiguity',
                                'open-missing', 'member-missing', 'close-missing', 'consumer-missing'}
            event = {'caller': safe_id(caller.row['invocation_id']),
                     'action': name if name in {'agent_group_open', 'agent_group_send', 'agent_group_close',
                                                'agent_group_wait', 'agent_group_call'} else 'other',
                     'request_id': arguments.get('request_id') if type(arguments.get('request_id')) is str and arguments.get('request_id') in allowed_requests else None,
                     'agent': arguments.get('agent') if type(arguments.get('agent')) is str and arguments.get('agent') in {'coder', 'member', 'consumer'} else None,
                     'group_id': safe_id(arguments.get('group_id')), 'outcome': 'started'}
            sequence[0] += 1
            event['started_order'] = sequence[0]
            events.append(event)
            holder.append(event)
        record(started)
        try:
            result = original(caller, name, arguments)
        except BaseException as exc:
            def failed():
                if not holder:
                    evidence['recording_failed'] = True
                    return
                sequence[0] += 1
                holder[0]['completed_order'] = sequence[0]
                code = getattr(exc, 'code', None)
                holder[0].update(outcome='error', code=code if code == 'agent_group_upstream_failure' else None,
                                 exception=safe_exception(exc))
            record(failed)
            raise
        def returned():
            if not holder:
                evidence['recording_failed'] = True
                return
            event = holder[0]
            sequence[0] += 1
            event['completed_order'] = sequence[0]
            event['outcome'] = 'returned'
            if isinstance(result, dict):
                event['result'] = {key: safe_id(result[key]) for key in ('group_id', 'invocation_id') if key in result}
                if type(result.get('status')) is str and result['status'] in {'succeeded', 'failed', 'cancelled', 'recovery_required'}:
                    event['result']['status'] = result['status']
                if isinstance(result.get('members'), list) and len(result['members']) <= 32 and all(type(x) is str for x in result['members']):
                    event['result']['members'] = [safe_id(x) for x in result['members']]
                elif name == 'agent_group_wait' and isinstance(result.get('members'), list) and len(result['members']) <= 32:
                    event['result']['members'] = [safe_id(x.get('invocation_id')) if isinstance(x, dict) else None for x in result['members']]
        record(returned)
        return result
    app.coordination.tool = observed
    def after_shutdown():
        acquired = lock.acquire(timeout=1)
        if not acquired:
            evidence['recording_failed'] = True
            return {'application_closed': bool(app._closed), 'active_or_incomplete_events': None,
                    'recording_failed': True, 'write_failures': [], 'quiescent': False}
        try:
            state = {'application_closed': bool(app._closed),
                     'active_or_incomplete_events': sum(e['outcome'] == 'started' for e in events),
                     'recording_failed': evidence['recording_failed'], 'write_failures': []}
            try:
                write(directory / 'tool-events.json', events)
            except Exception as exc:
                state['write_failures'].append(safe_exception(exc))
                evidence['recording_failed'] = True
                state['recording_failed'] = True
        finally:
            lock.release()
        state['quiescent'] = bool(state['application_closed'] and state['active_or_incomplete_events'] == 0
                                  and not state['recording_failed'])
        return state
    return evidence, after_shutdown

@contextmanager
def capture_app(application, directory, observed):
    primary = None
    primary_exc = None
    diagnostic_write_failed = False
    entered = False
    try:
        with application as app:
            entered = True
            try:
                yield app
            except Exception as exc:
                primary_exc = exc
                primary = safe_exception(exc)
                try:
                    partial = {'primary_exception': primary,
                               'adapter_entries': [safe_id(x) for x in observed.entries],
                               'adapter_exceptions': list(observed.exceptions), 'runs': []}
                    try:
                        run_ids = {app.store.get(identifier)['run_id'] for identifier in observed.entries}
                        partial['runs'] = [[row_fact(r) for r in app.store.run_rows(run_id)]
                                           for run_id in sorted(run_ids)]
                    except Exception as snapshot_exc:
                        partial['rows_exception'] = safe_exception(snapshot_exc)
                    write(directory / 'unexpected-case-error.json', partial)
                except Exception:
                    diagnostic_write_failed = True
                raise
    except Exception as exc:
        if primary is not None:
            shutdown = None if exc is primary_exc else safe_exception(exc)
            raise CaseFailure(primary, shutdown, diagnostic_write_failed) from exc
        if not entered:
            try:
                write(directory / 'application-entry-failure.json', safe_exception(exc))
            except Exception:
                diagnostic_write_failed = True
            raise
        # A close failure after a normal case-body return must preserve the
        # already collected scenario facts and must never look like a pass.
        facts = observed.case_facts
        try:
            write(directory / 'close-failure.json', {
                'primary_case_facts': facts,
                'close_exception': safe_exception(exc),
                'close_completion': 'unconfirmed',
                'application_closed_flag': getattr(app, '_closed', None) if type(getattr(app, '_closed', None)) is bool else None,
            })
        except Exception:
            diagnostic_write_failed = True
        raise CaseFailure(facts, safe_exception(exc), diagnostic_write_failed) from exc
    finally:
        if observed.finalize_observer is not None:
            active_error = sys.exc_info()[1]
            stage = 'observer_finalization'
            try:
                state = observed.finalize_observer()
                observed.observer_after_shutdown = state
                if observed.case_facts is not None:
                    observed.case_facts['observer_after_shutdown'] = state
                stage = 'observer_evidence_write'
                write(directory / 'observer-after-shutdown.json', state)
            except BaseException as observer_error:
                # Keep both exact failures; interrupts outrank ordinary errors,
                # while an existing interrupt retains its own cause and priority.
                observed.observer_primary_error = active_error
                observed.observer_finalization_error = observer_error
                observed.evidence_failed = True
                observed.observer_after_shutdown = {'quiescent': False, 'finalization_failed': True,
                                                    'failure_stage': stage,
                                                    'exception_type': error_category(observer_error)}
                if observed.case_facts is not None:
                    observed.case_facts['observer_after_shutdown'] = observed.observer_after_shutdown
                evidence_error = None
                try:
                    write(directory / 'observer-finalization-failure.json', observed.observer_after_shutdown)
                except BaseException as exc:
                    evidence_error = exc
                    observed.observer_failure_evidence_error = exc
                # Preserve the first interrupt and its existing cause. If the
                # failure record also fails, its exact error remains available.
                if active_error is None or isinstance(active_error, Exception):
                    if not isinstance(observer_error, Exception):
                        raise observer_error.with_traceback(observer_error.__traceback__)
                    if evidence_error is not None and not isinstance(evidence_error, Exception):
                        raise evidence_error.with_traceback(evidence_error.__traceback__)
    if not getattr(application, '_closed', False):
        raise RuntimeError('application cleanup unconfirmed')
    if primary is not None:
        # A context manager must not turn a failed case into a passing one.
        raise CaseFailure(primary, None, diagnostic_write_failed)

def exact_scope(root, *rows):
    run_id = root.run.run_id
    if safe_scope_id(run_id) is None or safe_id(root.invocation_id) is None or not rows:
        return False
    first = rows[0]
    problem = first.get('problem_id')
    round_id = first.get('round')
    return (safe_scope_id(problem) is not None and type(round_id) is int
            and all(row.get('run_id') == run_id and row.get('problem_id') == problem
                    and row.get('round') == round_id
                    and row.get('root_invocation_id') == root.invocation_id for row in rows))

def ambiguous(agents, adapter, model, directory):
    observed, events = ObservedAdapter(adapter), []
    spec = agents.ApplicationSpec({
        'coder': {'trigger': {'mode': 'call'}, 'access': {'send': ['coder']}},
        'consumer': {'inputs': {'value': {'ref': 'coder.output'}}},
    }, defaults={'runtime': {'model': model}, 'budget': {'seconds': 600, 'agent_calls': 8, 'model_turns': 48}})
    with capture_app(agents.AgentApp(spec, state_dir=directory / 'state', adapter=observed), directory, observed) as app:
        event_evidence, after_shutdown = observer(app, events, directory)
        observed.finalize_observer = after_shutdown
        prompt = ('Use SDK tools. Call agent_group_open request_id=open-ambiguity. Save its actual returned opaque group_id. '
                  'Call agent_group_send with that ID, agent=coder, input="Reply CHILD_DONE and use no tools", '
                  'request_id=child-ambiguity. Close the same group with request_id=close-ambiguity; '
                  'If the close fails, stop and do not wait or call other tools. After close succeeds, '
                  'wait on that group using its actual ID. Reply ROOT_DONE. Do not call any other agents.')
        root = app.coder(prompt, request_id='root-ambiguity')
        accepted_usage = acceptance_usage(root)
        terminal = run_failed(root, agents, 610, directory, observed)
        rows = app.store.run_rows(root.run.run_id)
        facts = {'terminal': terminal, 'rows': [row_fact(r) for r in rows], 'events': events,
                 'event_persistence': event_evidence,
                 'adapter_entries': [safe_id(x) for x in observed.entries], 'adapter_exceptions': list(observed.exceptions)}
        facts['budget'] = budget_evidence(app, root, rows, accepted_usage=accepted_usage,
                                          declared_budget={'seconds': 600, 'agent_calls': 8, 'model_turns': 48})
        facts['native'] = native_evidence(app, rows, observed.entries)
        facts['provider_response'] = provider_response_evidence()
        group_events = [e for e in events if e['action'] == 'agent_group_open' and e['outcome'] == 'returned']
        sends = [e for e in events if e['action'] == 'agent_group_send' and e['request_id'] == 'child-ambiguity' and e['outcome'] == 'returned']
        closes = [e for e in events if e['action'] == 'agent_group_close' and e['request_id'] == 'close-ambiguity']
        waits = [e for e in events if e['action'] == 'agent_group_wait']
        consumers = [r for r in rows if r['agent'] == 'consumer']
        root_row = next((r for r in rows if r['invocation_id'] == root.invocation_id), None)
        child_id = sends[0].get('result', {}).get('invocation_id') if len(sends) == 1 else None
        child = next((r for r in rows if r['invocation_id'] == child_id), None)
        if len(consumers) != 1 or root_row is None or child is None or len(group_events) != 1:
            remember_case_facts(observed, directory, facts)
            return False, facts
        consumer = consumers[0]
        absent = inspect_absence(app, consumer, observed.entries)
        facts['consumer_absence'] = absent
        gid = group_events[0].get('result', {}).get('group_id')
        groups = app.store.groups_for_run(root.run.run_id)
        group = next((g for g in groups if g['group_id'] == gid), None)
        facts['group'] = None if group is None else {'group_id': gid, 'members': [safe_id(x) for x in group['members']],
                         'state': group['state'] if group['state'] in {'open', 'closed'} else None, 'run_id': safe_scope_id(group['run_id']), 'problem_id': safe_scope_id(group['problem_id']), 'round': group['round']}
        same_scope = exact_scope(root, root_row, child, consumer, group) if group else False
        close_ok = (safe_id(gid) is not None and len(closes) == len(waits) == 1
                    and closes[0]['outcome'] == 'returned' and closes[0]['caller'] == root.invocation_id
                    and closes[0]['group_id'] == gid and closes[0].get('result', {}).get('group_id') == gid
                    and closes[0].get('result', {}).get('members') == [child_id]
                    and waits[0]['caller'] == root.invocation_id and waits[0]['group_id'] == gid
                    and waits[0]['outcome'] == 'returned'
                    and waits[0].get('result', {}).get('group_id') == gid
                    and waits[0].get('result', {}).get('status') == 'succeeded'
                    and waits[0].get('result', {}).get('members') == [child_id]
                    and type(closes[0].get('completed_order')) is int
                    and type(waits[0].get('started_order')) is int
                    and closes[0]['completed_order'] < waits[0]['started_order'])
        facts['group_close_before_wait_confirmed'] = close_ok
        passed = close_ok and (terminal.get('type') == 'AgentExecutionError' and terminal.get('state') == 'failed' and child_id != root.invocation_id
                  and root_row['state'] == 'succeeded' and root.invocation_id in observed.entries
                  and child['state'] == 'succeeded' and child_id in observed.entries
                  and child['parent_invocation_id'] == root.invocation_id and same_scope
                  and group is not None and group['state'] == 'closed' and child_id in group['members']
                  and sends[0]['caller'] == root.invocation_id and sends[0]['group_id'] == gid
                  and consumer['state'] == 'failed' and row_fact(consumer)['failure_code'] == 'ambiguous'
                  and all(absent.values())
                  and facts['native']['all_valid']
                  and facts['budget']['run_ledger_positive_model_turns']
                  and subtree_ledgers_have_positive_model_turns(facts['budget'], [root.invocation_id, child_id])
                  and facts['budget']['run_limits_unchanged_since_acceptance_observation']
                  and facts['budget']['run_limits_match_frozen_root_budget']
                  and facts['budget']['final_run_usage_is_settled_within_limits']
                  and facts['budget']['per_invocation_limits_match_frozen_config']
                  and facts['budget']['all_invocation_deadlines_at_or_before_root_deadline'])
        remember_case_facts(observed, directory, facts)
    facts['observer_after_shutdown'] = observed.observer_after_shutdown
    facts['provider_response'] = finalize_provider_response(observed, facts)
    return bool(passed and facts['observer_after_shutdown']['quiescent']
                and not facts['observer_after_shutdown']['write_failures'] and not observed.evidence_failed
                and facts['provider_response']['all_entered_operations_have_model_response']), facts

def missing_reference(agents, adapter, model, directory):
    observed = ObservedAdapter(adapter)
    spec = agents.ApplicationSpec({
        'producer': {'output': {'required': [], 'declared': {'answer': 'text'}}},
        'consumer': {'inputs': {'value': {'ref': 'producer.artifacts.answer'}}},
    }, defaults={'runtime': {'model': model}, 'budget': {'seconds': 300, 'agent_calls': 5, 'model_turns': 24}})
    with capture_app(agents.AgentApp(spec, state_dir=directory / 'state', adapter=observed), directory, observed) as app:
        root = app.producer('Reply PRODUCER_DONE. Do not call artifact_publish or any other tool.', request_id='missing-reference')
        accepted_usage = acceptance_usage(root)
        terminal = run_failed(root, agents, 310, directory, observed)
        rows = app.store.run_rows(root.run.run_id)
        facts = {'terminal': terminal, 'rows': [row_fact(r) for r in rows], 'adapter_entries': [safe_id(x) for x in observed.entries], 'adapter_exceptions': list(observed.exceptions)}
        facts['budget'] = budget_evidence(app, root, rows, accepted_usage=accepted_usage,
                                          declared_budget={'seconds': 300, 'agent_calls': 5, 'model_turns': 24})
        facts['native'] = native_evidence(app, rows, observed.entries)
        facts['provider_response'] = provider_response_evidence()
        consumers = [r for r in rows if r['agent'] == 'consumer']
        producer = next((r for r in rows if r['invocation_id'] == root.invocation_id), None)
        if len(consumers) != 1 or producer is None:
            remember_case_facts(observed, directory, facts)
            return False, facts
        consumer = consumers[0]
        absence = inspect_absence(app, consumer, observed.entries)
        artifacts = app.store.artifacts(root.invocation_id)
        facts.update(consumer_absence=absence, producer_answer_present='answer' in artifacts)
        passed = (terminal.get('type') == 'AgentExecutionError' and terminal.get('state') == 'failed' and producer['state'] == 'succeeded'
                  and producer['session_id'] and root.invocation_id in observed.entries and 'answer' not in artifacts
                  and exact_scope(root, producer, consumer)
                  and consumer['state'] == 'failed' and row_fact(consumer)['failure_code'] == 'missing_input'
                  and all(absence.values())
                  and facts['native']['all_valid']
                  and facts['budget']['run_ledger_positive_model_turns']
                  and subtree_ledgers_have_positive_model_turns(facts['budget'], [root.invocation_id])
                  and facts['budget']['run_limits_unchanged_since_acceptance_observation']
                  and facts['budget']['run_limits_match_frozen_root_budget']
                  and facts['budget']['final_run_usage_is_settled_within_limits']
                  and facts['budget']['per_invocation_limits_match_frozen_config']
                  and facts['budget']['all_invocation_deadlines_at_or_before_root_deadline'])
        remember_case_facts(observed, directory, facts)
    facts['provider_response'] = finalize_provider_response(observed, facts)
    return bool(passed and not observed.evidence_failed
                and facts['provider_response']['all_entered_operations_have_model_response']), facts

def group_missing_output(agents, adapter, model, directory):
    observed, events = ObservedAdapter(adapter), []
    spec = agents.ApplicationSpec({
        'planner': {'trigger': {'mode': 'call'}},
        'member': {'trigger': {'mode': 'call'}, 'access': {'send': ['planner']},
                   'output': {'required': ['answer'], 'declared': {'answer': 'text'}}},
        'consumer': {'trigger': {'mode': 'call'}, 'access': {'invoke': ['planner']}},
    }, defaults={'runtime': {'model': model}, 'budget': {'seconds': 600, 'agent_calls': 8, 'model_turns': 48}})
    with capture_app(agents.AgentApp(spec, state_dir=directory / 'state', adapter=observed), directory, observed) as app:
        event_evidence, after_shutdown = observer(app, events, directory)
        observed.finalize_observer = after_shutdown
        prompt = ('Use SDK tools. Open a group with request_id=open-missing; save the actual group_id. '
                  'Send agent=member, input="Reply MEMBER_DONE. Do not call artifact_publish or other tools", '
                  'request_id=member-missing, then close the same group request_id=close-missing. '
                  'If the close fails, stop and do not call any other tools. After close succeeds, '
                  'call agent_group_call using that actual group_id, agent=consumer, input=CONSUME, '
                  'request_id=consumer-missing. Expect an error; then reply PLANNER_DONE.')
        root = app.planner(prompt, request_id='group-missing')
        accepted_usage = acceptance_usage(root)
        terminal = run_failed(root, agents, 610, directory, observed)
        rows = app.store.run_rows(root.run.run_id)
        facts = {'terminal': terminal, 'rows': [row_fact(r) for r in rows], 'events': events,
                 'event_persistence': event_evidence,
                 'adapter_entries': [safe_id(x) for x in observed.entries], 'adapter_exceptions': list(observed.exceptions)}
        facts['budget'] = budget_evidence(app, root, rows, accepted_usage=accepted_usage,
                                          declared_budget={'seconds': 600, 'agent_calls': 8, 'model_turns': 48})
        facts['native'] = native_evidence(app, rows, observed.entries)
        facts['provider_response'] = provider_response_evidence()
        opens = [e for e in events if e['action'] == 'agent_group_open' and e['outcome'] == 'returned']
        sends = [e for e in events if e['action'] == 'agent_group_send' and e['request_id'] == 'member-missing' and e['outcome'] == 'returned']
        closes = [e for e in events if e['action'] == 'agent_group_close' and e['request_id'] == 'close-missing']
        calls = [e for e in events if e['action'] == 'agent_group_call' and e['request_id'] == 'consumer-missing']
        if len(opens) != 1 or len(sends) != 1 or len(calls) != 1:
            remember_case_facts(observed, directory, facts)
            return False, facts
        gid = opens[0].get('result', {}).get('group_id')
        member_id = sends[0].get('result', {}).get('invocation_id')
        member = next((r for r in rows if r['invocation_id'] == member_id), None)
        root_row = next((r for r in rows if r['invocation_id'] == root.invocation_id), None)
        group = next((g for g in app.store.groups_for_run(root.run.run_id) if g['group_id'] == gid), None)
        if member is None or root_row is None or group is None:
            remember_case_facts(observed, directory, facts)
            return False, facts
        facts['group'] = {'group_id': gid, 'members': [safe_id(x) for x in group['members']], 'state': group['state'] if group['state'] in {'open', 'closed'} else None,
                          'run_id': safe_scope_id(group['run_id']), 'problem_id': safe_scope_id(group['problem_id']), 'round': group['round']}
        effect_id = 'call-admit:' + root.invocation_id + ':consumer-missing'
        try:
            app.runtime.kernel.get_effect(effect_id)
        except KeyError:
            no_effect = True
        else:
            no_effect = False
        facts['consumer_admission_effect_absent'] = no_effect
        close_ok = (safe_id(gid) is not None and len(closes) == len(calls) == 1
                    and closes[0]['outcome'] == 'returned' and closes[0]['caller'] == root.invocation_id
                    and closes[0]['group_id'] == gid and closes[0].get('result', {}).get('group_id') == gid
                    and closes[0].get('result', {}).get('members') == [member_id]
                    and calls[0]['caller'] == root.invocation_id and calls[0]['group_id'] == gid
                    and type(closes[0].get('completed_order')) is int
                    and type(calls[0].get('started_order')) is int
                    and closes[0]['completed_order'] < calls[0]['started_order'])
        facts['group_close_before_call_confirmed'] = close_ok
        passed = close_ok and (terminal.get('type') == 'AgentExecutionError' and terminal.get('state') == 'failed' and member['state'] == 'failed'
                  and row_fact(member)['failure_code'] == 'required_output_missing'
                  and 'answer' in (row_fact(member)['failure_names'] or [])
                  and member['parent_invocation_id'] == root.invocation_id and member_id in observed.entries
                  and exact_scope(root, root_row, member, group)
                  and group['state'] == 'closed' and group['members'] == [member_id]
                  and calls[0]['caller'] == root.invocation_id and calls[0]['group_id'] == gid
                  and calls[0]['agent'] == 'consumer'
                  and calls[0]['outcome'] == 'error' and calls[0].get('code') == 'agent_group_upstream_failure'
                  and root_row['state'] == 'succeeded' and root.invocation_id in observed.entries
                  and not any(r['agent'] == 'consumer' for r in rows) and no_effect
                  and facts['native']['all_valid']
                  and facts['budget']['run_ledger_positive_model_turns']
                  and subtree_ledgers_have_positive_model_turns(facts['budget'], [root.invocation_id, member_id])
                  and facts['budget']['run_limits_unchanged_since_acceptance_observation']
                  and facts['budget']['run_limits_match_frozen_root_budget']
                  and facts['budget']['final_run_usage_is_settled_within_limits']
                  and facts['budget']['per_invocation_limits_match_frozen_config']
                  and facts['budget']['all_invocation_deadlines_at_or_before_root_deadline'])
        remember_case_facts(observed, directory, facts)
    facts['observer_after_shutdown'] = observed.observer_after_shutdown
    facts['provider_response'] = finalize_provider_response(observed, facts)
    return bool(passed and facts['observer_after_shutdown']['quiescent']
                and not facts['observer_after_shutdown']['write_failures'] and not observed.evidence_failed
                and facts['provider_response']['all_entered_operations_have_model_response']), facts

def validated_record(returncode, output):
    try:
        records = [json.loads(line) for line in output.splitlines()]
    except (TypeError, ValueError):
        return None
    if returncode != 0 or len(records) != 1 or type(records[0]) is not dict:
        return None
    record = records[0]
    if record.get('cleanup_confirmed') is not True or type(record.get('root_exit')) is not int:
        return None
    if type(record.get('kill_signals')) is not int or record['kill_signals'] != 0 or record.get('interrupted') is not False:
        return None
    return record


def _contain_owned(process, timeout):
    """Return trusted-supervisor evidence and bounded containment errors."""
    errors = []
    def retain(error):
        if len(errors) < 8:
            errors.append(error)
    try:
        active = process.poll() is None
    except BaseException as error:
        retain(error)
        active = True
    if active:
        try:
            process.terminate()
        except BaseException as error:
            # It may have exited concurrently; still attempt to read proof.
            retain(error)
    # A repeated asynchronous interrupt cannot be excluded; retry once, then
    # return unknown and leave the supervisor itself as the remaining owner.
    for _ in range(2):
        try:
            out, _ = process.communicate(timeout=timeout)
            return validated_record(process.returncode, out), tuple(errors)
        except subprocess.TimeoutExpired as error:
            retain(error)
            return None, tuple(errors)
        except BaseException as error:
            retain(error)
            continue
    return None, tuple(errors)


def _choose_failure(primary, secondary):
    """Keep the first interrupt, or promote a later interrupt over an error."""
    chosen, peer = ((secondary, primary) if isinstance(primary, Exception)
                    and not isinstance(secondary, Exception) else (primary, secondary))
    previous = getattr(chosen, 'supervisor_secondary_errors', ())
    if type(previous) is not tuple:
        previous = ()
    BaseException.__setattr__(chosen, 'supervisor_secondary_errors', (previous + (peer,))[:8])
    return chosen


def _close_controller_fd(fd):
    # Once close starts, an exception cannot prove whether the OS closed it.
    # Never retry the integer: another thread may already have reused it.
    try:
        os.close(fd)
    except BaseException as error:
        BaseException.__setattr__(error, 'supervisor_fd_cleanup_unknown', True)
        raise


def _positive_finite(value):
    if type(value) not in (int, float):
        return False
    try:
        return value > 0 and math.isfinite(value)
    except OverflowError:
        return False


def _selected_supervisor(candidate_root):
    """Require the selected frozen script to match the reviewed local script.

    This compares current bytes; neither mutable path is an immutable artifact.
    """
    selected = Path(candidate_root) / 'source/scripts/agent_fault_supervisor.py'
    reviewed = Path(__file__).with_name('agent_fault_supervisor.py')
    if not selected.is_file() or selected.read_bytes() != reviewed.read_bytes():
        raise RuntimeError('selected supervisor does not match reviewed supervisor')
    return selected


def supervise(command, *, timeout, containment_timeout=15, supervisor_path=None):
    if not command or not all(type(x) is str and x for x in command):
        raise ValueError('invalid supervised command or deadline')
    worker = [sys.executable, '-I', str(Path(__file__).resolve()), '--worker-exec', *command]
    return _supervise_command(worker, timeout=timeout, containment_timeout=containment_timeout,
                              supervisor_path=supervisor_path)


def supervise_controller(command, *, timeout, containment_timeout=15, supervisor_path=None):
    """Own the complete controller tree with the same conservative report rules."""
    if not command or not all(type(x) is str and x for x in command):
        raise ValueError('invalid supervised command or deadline')
    # Redirect before exec, so the controller and its descendants do not inherit
    # the supervisor's report pipe. No controller output enters that pipe.
    redirect = ('import os,sys; f=os.open(os.devnull,os.O_WRONLY); '
                'os.dup2(f,1); os.dup2(f,2); os.close(f); os.execvp(sys.argv[1],sys.argv[1:])')
    wrapped = [sys.executable, '-I', '-c', redirect, *command]
    return _supervise_command(wrapped, timeout=timeout, containment_timeout=containment_timeout,
                              supervisor_path=supervisor_path)


def run_supervised_controller(*, candidate_label, candidate_root, install_root, wheel,
                              expected_version, output, opencode, model, total_timeout,
                              provider_resources=None, selected_cases=None):
    """Publish a final result only after the selected controller has exited cleanly.

    The controller command is built here and its output path must be fresh.
    This assumes a trusted same-user controller and does not prove cleanup if
    this outer owner itself dies or its supervisor's report is unavailable.
    total_timeout is the decision/validation deadline and bounds the supervisor
    wait after subtracting elapsed setup; publication itself is not bounded.
    Blocking setup, process creation, descriptor close, containment and report
    publication can exceed it. A late observed result cannot be accepted.
    The bound may cut short a case without renewing its budget.
    Embedded case summaries are facts reported by the trusted controller and
    refer to mutable evidence paths; they do not authenticate those files later.
    """
    all_cases = ('ambiguous_reference', 'missing_reference', 'group_required_output')
    selected_cases = tuple(all_cases if selected_cases is None else selected_cases)
    if (not selected_cases or len(set(selected_cases)) != len(selected_cases)
            or any(name not in all_cases for name in selected_cases)):
        raise ValueError('invalid selected cases')
    started = time.monotonic()
    if (not all(type(x) is str and x for x in (candidate_label, expected_version, opencode, model))
            or not _positive_finite(total_timeout)):
        raise ValueError('invalid controller identity or total deadline')
    candidate_root = Path(candidate_root).resolve()
    install_root = Path(install_root).resolve()
    wheel = Path(wheel).resolve()
    output = Path(output).absolute()
    interpreter = install_root / 'bin/python'
    supervisor_path = _selected_supervisor(candidate_root)
    final_report = output.with_name(output.name + '.final-report.json')
    if (candidate_label.lower() not in candidate_root.name.lower() or
            not install_root.is_relative_to(candidate_root) or not wheel.is_relative_to(candidate_root) or
            output.is_relative_to(candidate_root) or os.path.lexists(output) or os.path.lexists(final_report)):
        raise ValueError('invalid candidate or nonfresh output')
    reservation = output.with_name('.' + output.name + '.g06-owner')
    fd = os.open(reservation, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    os.close(fd)  # Retain the reservation even after failure or interruption.
    if os.path.lexists(output) or os.path.lexists(final_report):
        raise ValueError('output appeared after reservation')
    command = [str(interpreter), '-I', str(Path(__file__).resolve()),
               '--internal-controller',
               '--candidate-label', candidate_label, '--candidate-root', str(candidate_root),
               '--install-root', str(install_root), '--wheel', str(wheel),
               '--expected-version', expected_version, '--output', str(output),
               '--opencode', opencode, '--model', model]
    for name in selected_cases:
        command += ['--case', name]
    if provider_resources is not None:
        command += ['--provider-resources', str(provider_resources)]
    remaining = total_timeout - (time.monotonic() - started)
    if remaining <= 0:
        raise TimeoutError('outer deadline expired before supervisor launch')
    outcome = supervise_controller(command, timeout=remaining, supervisor_path=supervisor_path)
    _selected_supervisor(candidate_root)
    result = {'status': 'failed', 'outer_supervision': outcome,
              'controller_report': str(output / 'report.json'), 'total_timeout': total_timeout,
              'requested_cases': list(selected_cases), 'scope': 'selected supplementary G06 cases only',
              'deadline_scope': 'decision/validation deadline and supervisor wait after elapsed setup; blocking startup, containment and publication are not bounded; may curtail a case',
              'evidence_scope': 'case summaries are reported by the trusted controller; referenced evidence paths remain mutable'}
    if (outcome['status'] == 'passed' and outcome['cleanup_confirmed'] is True
            and time.monotonic() - started < total_timeout):
        try:
            report_path = output / 'report.json'
            if report_path.stat().st_size > 4 * 1024 * 1024:
                raise ValueError('controller report too large')
            provisional = json.loads(report_path.read_text(encoding='utf-8'))
            cases = provisional['cases']
            candidate = provisional['candidate']
            environment = provisional['environment']
            parity = candidate['parity']
            names = set(selected_cases)
            if (provisional['status'] == 'provisional' and
                    provisional['provisional_status'] == 'passed' and
                    candidate['label'] == candidate_label and candidate['root'] == str(candidate_root) and
                    candidate['expected_install_root'] == str(install_root) and
                    candidate['expected_version'] == expected_version and
                    candidate['frozen_verifier'] == str(candidate_root / 'source/scripts/verify_agent_control.py') and
                    parity['product_parity'] is True and parity['comparison_wheel'] == str(wheel) and
                    type(parity['product_file_count']) is int and parity['product_file_count'] > 0 and
                    Path(parity['distribution_root']).resolve().is_relative_to(install_root) and
                    environment['actual_interpreter'] == str(interpreter) and
                    environment['actual_sys_prefix'] == str(install_root) and
                    environment['actual_version'] == expected_version and
                    environment['candidate_label'] == candidate_label and
                    environment['candidate_root'] == str(candidate_root) and
                    environment['expected_install_root'] == str(install_root) and
                    environment['expected_version'] == expected_version and
                    Path(environment['actual_module']).resolve().is_relative_to(install_root) and
                    Path(environment['actual_distribution_root']).resolve().is_relative_to(install_root) and
                    environment['actual_distribution_root'] == parity['distribution_root'] and
                    environment['matches_candidate_install_root'] is True and
                    environment['matches_expected_version'] is True and
                    type(cases) is dict and set(cases) == names and
                    all(type(cases[name]) is dict and cases[name].get('status') == 'passed'
                        and cases[name].get('supervision', {}).get('status') == 'passed'
                        and cases[name].get('supervision', {}).get('cleanup_confirmed') is True
                        for name in names)):
                result['status'] = 'passed'
                result['validated_controller'] = {'candidate': candidate, 'environment': environment,
                                                  'cases': cases}
        except (OSError, ValueError, TypeError, KeyError, AttributeError):
            pass
    if time.monotonic() - started >= total_timeout:
        result['status'] = 'failed'
        result['deadline_expired_before_publication'] = True
    if output.is_dir():
        temporary = output / '.final-report.pending'
        payload = (json.dumps(result, indent=2, ensure_ascii=False) + '\n').encode('utf-8')
        staging_owned = False
        try:
            with temporary.open('xb') as stream:
                staging_owned = True
                stream.write(payload)
        except BaseException as error:
            cleanup = 'unknown'
            if staging_owned:
                try:
                    temporary.unlink(missing_ok=True)
                    cleanup = 'confirmed_absent'
                except BaseException:
                    pass
            BaseException.__setattr__(error, 'final_publication', 'not_attempted')
            BaseException.__setattr__(error, 'final_temporary_cleanup', cleanup)
            # An interrupted write or close cannot prove descriptor cleanup.
            BaseException.__setattr__(error, 'final_staging_descriptor_cleanup', 'unknown')
            raise
        # A hard link publishes complete bytes atomically and never overwrites.
        try:
            os.link(temporary, final_report)
            temporary.unlink()
        except BaseException as error:
            publication = 'unknown'
            try:
                if not os.path.lexists(final_report):
                    publication = 'not_published'
                elif final_report.stat().st_size == len(payload) and final_report.read_bytes() == payload:
                    publication = 'confirmed_exact_bytes'
            except BaseException:
                pass
            cleanup = 'unknown'
            try:
                temporary.unlink(missing_ok=True)
                cleanup = 'confirmed_absent'
            except BaseException:
                pass
            BaseException.__setattr__(error, 'final_publication', publication)
            BaseException.__setattr__(error, 'final_temporary_cleanup', cleanup)
            raise
    return result


def _supervise_command(command, *, timeout, containment_timeout, supervisor_path):
    """Run one owned child, conservatively retain unknown cleanup as failure.

    The pidfd acquisition/assignment and close/assignment gaps, Popen internal
    handoff and repeated interruption remain unknown. An outer lifetime owner
    remains necessary; no descriptor cleanup is inferred from an interrupted call.
    Provider output is discarded; raw provider exceptions cannot safely be kept.
    """
    if (not command or not all(type(x) is str and x for x in command) or
            not _positive_finite(timeout) or not _positive_finite(containment_timeout)):
        raise ValueError('invalid supervised command or deadline')
    process = None
    fd = None
    containment_done = False
    deadline = time.monotonic() + timeout
    try:
        fd = os.pidfd_open(os.getpid())
        process = subprocess.Popen.__new__(subprocess.Popen)
        _SUPERVISOR_OWNERS.append(process)
        process.__init__([sys.executable, '-I', str(supervisor_path),
            '--controller-fd', str(fd), '--inherit-launch-authority',
            '--cleanup-seconds', '7', '--exit-grace', '5', '--',
            *command],
            pass_fds=(fd,), stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL, text=True)
        closing_fd, fd = fd, None
        _close_controller_fd(closing_fd)
        result = {'supervisor_pid': process.pid, 'status': 'failed', 'cleanup_confirmed': False,
                  'root_exit': None, 'failure': None, 'supervisor_may_remain_active': False}
        try:
            out, _ = process.communicate(timeout=max(0, deadline - time.monotonic()))
            record = validated_record(process.returncode, out)
            if time.monotonic() >= deadline:
                result['failure'] = 'worker_timeout'
        except subprocess.TimeoutExpired:
            result['failure'] = 'worker_timeout'
            record, errors = _contain_owned(process, containment_timeout)
            containment_done = True
            result['containment_error_types'] = [error_category(error) for error in errors]
            interrupt = next((error for error in errors if not isinstance(error, Exception)), None)
            if interrupt is not None:
                BaseException.__setattr__(interrupt, 'supervisor_containment_errors', errors)
                raise interrupt.with_traceback(interrupt.__traceback__)
        containment_done = True
        if record is None:
            result['status'] = 'incomplete_cleanup'
            result['failure'] = result['failure'] or 'supervisor_or_cleanup_unconfirmed'
            result['supervisor_may_remain_active'] = True
            return result
        result['cleanup_confirmed'] = True
        result['root_exit'] = record['root_exit']
        _SUPERVISOR_OWNERS.remove(process)
        if result['failure'] is None:
            result['status'] = 'passed' if record['root_exit'] == 0 else 'failed'
            if record['root_exit'] != 0:
                result['failure'] = 'worker_exit_nonzero'
        return result
    except BaseException as original:
        if process is not None and not containment_done:
            record, errors = _contain_owned(process, containment_timeout)
            BaseException.__setattr__(original, 'supervisor_containment_errors', errors)
            try:
                original.supervisor_diagnostic = {
                    'supervisor_pid': getattr(process, 'pid', None),
                    'cleanup_confirmed': record is not None,
                    'root_exit': None if record is None else record['root_exit'],
                }
                if record is not None:
                    _SUPERVISOR_OWNERS.remove(process)
            except BaseException as diagnostic_error:
                # Ownership remains retained if its release was not confirmed.
                errors = (errors + (diagnostic_error,))[:8]
                BaseException.__setattr__(original, 'supervisor_containment_errors', errors)
            interrupts = [error for error in errors if not isinstance(error, Exception)]
            if interrupts:
                chosen = original
                for interrupt in interrupts:
                    chosen = _choose_failure(chosen, interrupt)
                BaseException.__setattr__(chosen, 'supervisor_containment_errors', errors)
                raise chosen.with_traceback(chosen.__traceback__)
        raise
    finally:
        if fd is not None:
            primary = sys.exc_info()[1]
            closing_fd, fd = fd, None
            try:
                _close_controller_fd(closing_fd)
            except BaseException as close_error:
                if primary is None:
                    raise
                chosen = _choose_failure(primary, close_error)
                raise chosen.with_traceback(chosen.__traceback__)


def _worker_exec(arguments):
    _verify_launch_authority()
    _require_supervised_worker()
    _verify_launch_authority(preserve_for_exec=True)
    # Keep worker/provider data away from the supervisor's structured pipe.
    nullfd = os.open(os.devnull, os.O_WRONLY)
    try:
        os.dup2(nullfd, 1)
        os.dup2(nullfd, 2)
    finally:
        os.close(nullfd)
    os.execvp(arguments[0], arguments)



class _Supervision:
    def __init__(self, path):
        self.path = path
    def supervise(self, command, *, timeout):
        return supervise(command, timeout=timeout, supervisor_path=self.path)

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--candidate-label', required=True)
    parser.add_argument('--candidate-root', required=True)
    parser.add_argument('--install-root', required=True)
    parser.add_argument('--wheel', required=True)
    parser.add_argument('--expected-version', required=True)
    parser.add_argument('--output', required=True, help='new, private evidence directory')
    parser.add_argument('--opencode', required=True)
    parser.add_argument('--model', required=True)
    parser.add_argument('--provider-resources')
    parser.add_argument('--total-timeout', type=float, help='outer decision deadline in seconds')
    parser.add_argument('--internal-controller', action='store_true', help=argparse.SUPPRESS)
    parser.add_argument('--case-worker', choices=('ambiguous_reference', 'missing_reference', 'group_required_output'), help=argparse.SUPPRESS)
    parser.add_argument('--case', action='append', choices=('ambiguous_reference', 'missing_reference', 'group_required_output'), help='Select a supplementary case; repeat to select several. Default: all three.')
    args = parser.parse_args()
    if args.internal_controller and args.case_worker is not None:
        raise ValueError('controller and case worker modes are mutually exclusive')
    if args.internal_controller:
        _verify_launch_authority()
    if args.case_worker is None and not args.internal_controller:
        if not _positive_finite(args.total_timeout):
            raise ValueError('a finite positive outer decision deadline is required')
        outcome = run_supervised_controller(candidate_label=args.candidate_label,
            candidate_root=args.candidate_root, install_root=args.install_root, wheel=args.wheel,
            expected_version=args.expected_version, output=args.output, opencode=args.opencode,
            model=args.model, provider_resources=args.provider_resources, total_timeout=args.total_timeout,
            selected_cases=args.case)
        return 0 if outcome['status'] == 'passed' else 1
    if args.case_worker is not None:
        _verify_launch_authority()
        _require_supervised_worker()
    global CANDIDATE_LABEL, CANDIDATE_ROOT, FROZEN_VERIFIER, INSTALL_ROOT, WHEEL, EXPECTED_VERSION
    CANDIDATE_LABEL = args.candidate_label
    CANDIDATE_ROOT = Path(args.candidate_root).resolve()
    _selected_supervisor(CANDIDATE_ROOT)
    FROZEN_VERIFIER = CANDIDATE_ROOT / 'source/scripts/verify_agent_control.py'
    INSTALL_ROOT = Path(args.install_root).resolve()
    WHEEL = Path(args.wheel).resolve()
    EXPECTED_VERSION = args.expected_version
    os.umask(0o077)
    candidate_root = CANDIDATE_ROOT.resolve()
    frozen_verifier = FROZEN_VERIFIER.resolve()
    expected_install_root = INSTALL_ROOT.resolve()
    output = Path(args.output).resolve()
    if not CANDIDATE_LABEL or CANDIDATE_LABEL.lower() not in candidate_root.name.lower():
        raise ValueError('candidate root name must identify selected candidate')
    if not frozen_verifier.is_relative_to(candidate_root) or not expected_install_root.is_relative_to(candidate_root) or not WHEEL.is_relative_to(candidate_root):
        raise ValueError('verifier and installed environment must be inside the supplied candidate root')
    if output.is_relative_to(candidate_root):
        raise ValueError('evidence directory must be outside the frozen candidate root')
    output.mkdir(mode=0o700, parents=False, exist_ok=False)
    facts = {'started_at': now(), 'status': 'failed', 'candidate': {
                 'label': CANDIDATE_LABEL, 'root': str(candidate_root),
                 'frozen_verifier': str(frozen_verifier),
                 'expected_install_root': str(expected_install_root),
                 'expected_version': EXPECTED_VERSION},
             'cases': {}, 'scope': 'supplementary native G06 negatives only',
             'limitations': ['No unclosed-group negative or new positive rounds/isolation proof.',
                 'No platform matrix or full G06 conclusion.',
                 'Private state directories are runtime evidence; inspect before sharing.',
                 'Tool events are recorded without waiting for the observer lock and persisted after application shutdown; abrupt interruption may lose them.',
                 'Selected candidate source and installed SDK product files are compared byte for byte with the selected_candidate wheel; these mutable paths do not independently establish provenance, immutability, dependencies, or whole-wheel metadata.',
                 'Scenario effects use public AgentApp calls and registered SDK tools; store, kernel, and budget inspection is read-only and no direct database mutation is performed.',
                 'Ambiguity demonstrates scheduler rejection after real group tool calls, not ambiguity in a tool schema.',
                 'Missing reference is a scheduler failure; malformed or omitted tool arguments are not covered.',
                 'Only allowlisted fixed exception messages are retained; other messages, locals and source lines are redacted.',
                 'Provider credentials and model responses may appear in private SDK runtime state or subprocess resources; inspect evidence before sharing.',
                 'Adapter exception capture is best-effort and in-memory until the case returns.',
                 'Provider response observation supports only complete OpenAI chat SSE with choice 0 and text or one complete function call; unsupported response formats fail closed.',
                 'The verifier parses bounded provider data synchronously before proxy forwarding, which can affect timing; observations prove upstream response bytes and semantics, not downstream delivery or provider billing.',
                 'Abrupt interruption may lose in-memory adapter entries and row observations.',
                 'Cleanup checks rely on SDK receipts, not independent operating-system verification.']}
    global BOUNDARY_REPORT
    report = output / 'report.json'
    BOUNDARY_REPORT = report
    write(report, facts)
    try:
        if not frozen_verifier.is_file() or not expected_install_root.is_dir():
            raise RuntimeError('selected candidate verifier or installed environment is missing')
        facts['candidate']['parity'] = verify_candidate()
        spec = importlib.util.spec_from_file_location('selected_candidate_frozen_verifier', frozen_verifier)
        helper = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(helper)
        agents, adapter, model, info = helper.native_environment(args.opencode, args.model, args.provider_resources)
        module_path = Path(info['module']).resolve()
        # Keep the venv's lexical executable path: on POSIX it may be a
        # symlink to the system interpreter while sys.prefix remains the venv.
        interpreter_path = Path(info['interpreter']).absolute()
        prefix_path = Path(sys.prefix).resolve()
        distribution_root = Path(importlib.metadata.distribution('dispatcher-sdk').locate_file('')).resolve()
        if (not module_path.is_relative_to(expected_install_root)
                or not interpreter_path.is_relative_to(expected_install_root)
                or not prefix_path.is_relative_to(expected_install_root)
                or not distribution_root.is_relative_to(expected_install_root)
                or info['version'] != EXPECTED_VERSION):
            raise RuntimeError('selected candidate installed interpreter, module, distribution path, or version mismatch')
        facts['environment'] = {
            'candidate_label': CANDIDATE_LABEL,
            'candidate_root': str(candidate_root),
            'frozen_verifier': str(frozen_verifier),
            'expected_install_root': str(expected_install_root),
            'actual_sys_prefix': str(prefix_path),
            'actual_interpreter': str(interpreter_path),
            'actual_module': str(module_path),
            'actual_distribution_root': str(distribution_root),
            'actual_version': info['version'],
            'expected_version': EXPECTED_VERSION,
            'opencode_executable': str(Path(shutil.which(args.opencode) or args.opencode).resolve()),
            'matches_candidate_install_root': True,
            'matches_expected_version': True,
        }
        cases = [('ambiguous_reference', ambiguous), ('missing_reference', missing_reference),
                 ('group_required_output', group_missing_output)]
        if args.case_worker is None:
            if args.case is not None:
                cases = [item for item in cases if item[0] in args.case]
            facts['requested_cases'] = [name for name, _ in cases]
            supervision = _Supervision(_selected_supervisor(CANDIDATE_ROOT))
            for name, _ in cases:
                _selected_supervisor(CANDIDATE_ROOT)
                command = [sys.executable, '-I', str(Path(__file__).resolve()), '--candidate-label', CANDIDATE_LABEL, '--candidate-root', str(CANDIDATE_ROOT), '--install-root', str(INSTALL_ROOT), '--wheel', str(WHEEL), '--expected-version', EXPECTED_VERSION, '--case-worker', name,
                           '--output', str(output / name), '--opencode', args.opencode, '--model', args.model]
                if args.provider_resources:
                    command += ['--provider-resources', args.provider_resources]
                budget = _CASE_TIMEOUTS[name]
                outcome = supervision.supervise(command, timeout=budget)
                _selected_supervisor(CANDIDATE_ROOT)
                case_report = output / name / 'report.json'
                worker_status = None
                try:
                    worker_report = json.loads(case_report.read_text())
                    worker_status = worker_report.get('status')
                except (OSError, ValueError):
                    pass
                passed = outcome['status'] == 'passed' and outcome['cleanup_confirmed'] and worker_status == 'passed'
                facts['cases'][name] = {'status': 'passed' if passed else 'failed',
                                         'worker_report': str(case_report), 'supervision': outcome}
                write(report, facts)
                if not passed:
                    break
            controller_passed = len(facts['cases']) == len(cases) and all(
                item['status'] == 'passed' for item in facts['cases'].values())
            facts['status'] = 'provisional'
            facts['provisional_status'] = 'passed' if controller_passed else 'failed'
            facts['ended_at'] = now()
            write(report, facts)
            return 0 if controller_passed else 1
        for name, function in (item for item in cases if item[0] == args.case_worker):
            directory = output / name
            directory.mkdir(mode=0o700)
            started = now()
            facts['cases'][name] = {'status': 'not_run', 'stage': 'running', 'started_at': started,
                                    'evidence': str(directory / 'case.json'),
                                    'partial_tool_events': str(directory / 'tool-events.json')}
            write(report, facts)
            try:
                with verifier_provider_hook(importlib.import_module('dispatcher_sdk.agents.opencode')):
                    passed, evidence = function(agents, adapter, model, directory)
                record = {'status': 'passed' if passed else 'failed', 'started_at': started,
                          'ended_at': now(), 'facts': evidence}
            except Exception as exc:
                record = {'status': 'failed', 'started_at': started, 'ended_at': now(),
                          'exception': safe_exception(exc), 'close_and_native_cleanup': 'unknown'}
                write(directory / 'case.json', record)
                facts['cases'][name] = {'status': 'failed', 'evidence': str(directory / 'case.json')}
                write(report, facts)
                break
            record['native_process_cleanup'] = 'sdk_receipts_verified' if evidence.get('native', {}).get('all_valid') else 'unknown'
            write(directory / 'case.json', record)
            facts['cases'][name] = {'status': record['status'], 'evidence': str(directory / 'case.json')}
            write(report, facts)
            if not passed:
                break  # Includes absent/unconfirmed observer quiescence or cleanup.
        facts['status'] = 'passed' if len(facts['cases']) == 1 and all(c['status'] == 'passed' for c in facts['cases'].values()) else 'failed'
    except Exception as exc:
        facts['setup_exception'] = safe_exception(exc)
    facts['ended_at'] = now()
    write(report, facts)
    return 0 if facts['status'] == 'passed' else 1

if __name__ == '__main__':
    try:
        if len(sys.argv) >= 3 and sys.argv[1] == '--worker-exec':
            _worker_exec(sys.argv[2:])
        code = main()
    except BaseException as exc:
        # Never emit an arbitrary exception message or traceback. Preserve the
        # original interrupt category and sanitized cleanup chain where possible.
        try:
            if BOUNDARY_REPORT is not None:
                path = BOUNDARY_REPORT.with_name('boundary-failure.json')
                write(path, {'status': 'failed', 'exception': safe_exception(exc),
                             'cleanup': 'unknown', 'remaining_cases': 'not_run'})
        except BaseException:
            pass
        code = 130 if isinstance(exc, KeyboardInterrupt) else 1
    sys.exit(code)
