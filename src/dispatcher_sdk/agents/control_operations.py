"""Agent-owned control intents, projected only from an original SDK effect.

All methods are trusted host interfaces. The host serializes them with its
application lock and captures caller identity and budget from the SDK context.
The ledger does not own Kernel authority or establish cleanup.
"""
from __future__ import annotations

import json
import time

from dispatcher_sdk.execution_kernel.budget import BudgetEnvelope
from dispatcher_sdk.execution_kernel.contracts import EffectRecord
from .store import AgentConflictError, encode


class ControlAuthorityError(PermissionError):
    """Trusted authority ended or cannot currently be established."""
    def __init__(self, code):
        self.code = code
        super().__init__(code)


def initialize_control_operations(db):
    db.execute("""CREATE TABLE IF NOT EXISTS agent_control_intents (
        caller TEXT NOT NULL, request_id TEXT NOT NULL, content TEXT NOT NULL,
        state TEXT NOT NULL, PRIMARY KEY(caller,request_id))""")


class ControlOperations:
    def __init__(self, store, services, kernel, *, _initialize_schema: bool = True):
        self.store, self.services, self.kernel = store, services, kernel
        if _initialize_schema:
            with store.transaction() as db:
                initialize_control_operations(db)

    @staticmethod
    def _identifier(value):
        return type(value) is str and bool(value.strip()) and len(value) <= 256

    @staticmethod
    def _allowed(role, config, action):
        try:
            allowed = config['access'][action]
            return type(allowed) is list and (role in allowed or '*' in allowed)
        except (KeyError, TypeError):
            return False

    def _authorization(self, caller, operation, target, current_config):
        if operation == 'cancel':
            child = self.store.get(target)
            if any(child[k] != caller[k] for k in ('run_id', 'root_invocation_id', 'problem_id')):
                raise PermissionError('target is outside caller scope')
            seen, parent = set(), child['parent_invocation_id']
            while parent is not None and parent != caller['invocation_id']:
                if parent in seen:
                    raise PermissionError('invalid invocation ancestry')
                seen.add(parent)
                parent = self.store.get(parent)['parent_invocation_id']
            if parent != caller['invocation_id'] or not self._allowed(caller['agent'], child['config'], 'cancel'):
                raise PermissionError('target is not an authorized descendant')
            return None
        plan = self.store.plan(caller['run_id'])
        definition = None if plan is None else plan['document'].get('roles', {}).get(target)
        frozen = None if definition is None else definition.get('config')
        if (not isinstance(frozen, dict) or frozen.get('lifetime') != 'service'
                or not isinstance(current_config, dict) or current_config.get('lifetime') != 'service'
                or not self._allowed(caller['agent'], frozen, 'resume')
                or not self._allowed(caller['agent'], current_config, 'resume')):
            raise PermissionError('service resume is not authorized')
        service = self.services.service_status(target)
        if service is None:
            raise PermissionError('service has no established identity')
        return {'service_id': service['service_id'], 'generation': service['control_generation']}

    def preflight(self, caller_invocation_id, request_id, operation, target, origin, *, current_config=None):
        """Validate local policy before preparing any SDK effect; never mutate."""
        if not all(self._identifier(x) for x in (caller_invocation_id, request_id, target)) or operation not in ('cancel', 'resume'):
            raise ValueError('invalid control request')
        caller = self.store.get(caller_invocation_id)
        if type(origin) is not dict or set(origin) != {'identity', 'budget_envelope'}:
            raise ValueError('invalid trusted origin')
        identity = origin['identity']
        if type(identity) is not dict or set(identity) != {'effect_id', 'execution_id', 'lease_id', 'attempt', 'fence'}:
            raise ValueError('invalid trusted execution identity')
        if (not all(self._identifier(identity[k]) for k in ('effect_id', 'execution_id', 'lease_id'))
                or any(type(identity[k]) is not int or identity[k] < 1 for k in ('attempt', 'fence'))
                or caller['command'] is None or caller['command']['execution_id'] != identity['execution_id']):
            raise ControlAuthorityError('agent_control_unknown')
        envelope = BudgetEnvelope.from_dict(origin['budget_envelope'])
        budget = envelope.view()
        if budget.remaining_work_seconds is None:
            raise ControlAuthorityError('agent_control_unknown')
        if budget.remaining_work_seconds <= 0:
            raise ControlAuthorityError('agent_authority_ended')
        if caller['cancel_requested'] or time.time() >= caller['deadline']:
            raise ControlAuthorityError('agent_authority_ended')
        with self.store.transaction(_read_only=True) as db:
            existing = db.execute('SELECT content FROM agent_control_intents WHERE caller=? AND request_id=?',
                                  (caller_invocation_id, request_id)).fetchone()
        if existing is not None:
            saved = json.loads(existing['content'])
            saved_envelope = BudgetEnvelope.from_dict(saved['origin']['budget_envelope'])
            if (saved['operation'] != operation or saved['target'] != target
                    or saved['origin']['identity'] != identity
                    or saved_envelope.constraints != envelope.constraints
                    or saved_envelope.started_at != envelope.started_at):
                raise AgentConflictError('control request identity has different content')
            # A fresh checkpoint is normal on replay, but it cannot replace
            # the original intent's clock evidence, deadlines or constraints.
            original_budget = saved_envelope.view()
            if original_budget.remaining_work_seconds is None:
                raise ControlAuthorityError('agent_control_unknown')
            if original_budget.remaining_work_seconds <= 0:
                raise ControlAuthorityError('agent_authority_ended')
            return saved
        service = self._authorization(caller, operation, target, current_config)
        request = {'operation': operation, 'target': target, 'request_id': request_id}
        response = {'status': 'requested'}
        content = {'operation': operation, 'target': target, 'origin': origin,
                   'effect_request': request, 'effect_response': response,
                   'run_id': caller['run_id'], 'root_invocation_id': caller['root_invocation_id'],
                   'problem_id': caller['problem_id'], 'caller_deadline': caller['deadline'], 'service': service}
        return content

    def request(self, caller_invocation_id, request_id, operation, target, origin, *, current_config=None):
        """Persist inside the effect callback, rechecking policy under host lock.

        The host preflights before preparing the SDK effect, so ordinary model
        denial does not create an uncertain effect. A failure here still stays
        uncertain; no action has been projected from this callback.
        """
        content = self.preflight(caller_invocation_id, request_id, operation, target, origin,
                                 current_config=current_config)
        encoded = encode(content)
        with self.store.transaction() as db:
            existing = db.execute('SELECT content FROM agent_control_intents WHERE caller=? AND request_id=?',
                                  (caller_invocation_id, request_id)).fetchone()
            if existing is not None and existing['content'] != encoded:
                raise AgentConflictError('control request identity has different content')
            if existing is None:
                db.execute('INSERT INTO agent_control_intents VALUES(?,?,?,?)',
                           (caller_invocation_id, request_id, encoded, 'requested'))
        return content['effect_response']

    def project(self, caller_invocation_id, request_id, *, current_config=None):
        """Check original effect and fenced caller before projecting under host lock."""
        with self.store.transaction(_read_only=True) as db:
            row = db.execute('SELECT content,state FROM agent_control_intents WHERE caller=? AND request_id=?',
                             (caller_invocation_id, request_id)).fetchone()
        if row is None:
            return 'unknown'
        if row['state'] != 'requested':
            return row['state']
        content = json.loads(row['content'])
        identity = content['origin']['identity']
        try:
            effect = self.kernel.get_effect(identity['effect_id'])
            if not isinstance(effect, EffectRecord):
                return 'unknown'
            if any(getattr(effect, k) != v for k, v in identity.items()) or effect.name != 'agent.control.admission':
                return 'unknown'
            if (encode(effect.request) != encode(content['effect_request'])
                    or any(getattr(effect, k) is not None for k in ('recovery_id', 'recovery_decision', 'resolved_at', 'indeterminate_at'))):
                return 'unknown'
            if effect.state in ('prepared', 'performing'):
                return 'requested'
            if (effect.state != 'committed' or effect.committed_at is None
                    or encode(effect.response) != encode(content['effect_response'])):
                return 'unknown'
            caller = self.store.get(caller_invocation_id)
            budget = BudgetEnvelope.from_dict(content['origin']['budget_envelope']).view()
            execution = self.kernel.get(identity['execution_id'])
            if (caller['cancel_requested'] or caller['deadline'] != content['caller_deadline']
                    or any(caller[k] != content[k] for k in ('run_id', 'root_invocation_id', 'problem_id'))
                    or time.time() >= content['caller_deadline']
                    or budget.remaining_work_seconds is None or budget.remaining_work_seconds <= 0
                    or execution.state not in ('running', 'succeeded')
                    or execution.attempt != identity['attempt'] or execution.fence != identity['fence']):
                return 'unknown'
            if execution.state == 'running':
                lease = execution.lease
                if (lease is None or lease.lease_id != identity['lease_id']
                        or lease.expires_at <= max(time.time(), budget.observed_at)):
                    return 'unknown'
            current_service = self._authorization(caller, content['operation'], content['target'], current_config)
            if content['operation'] == 'cancel':
                with self.store.transaction() as db:
                    current = db.execute('SELECT state,content FROM agent_control_intents WHERE caller=? AND request_id=?',
                                         (caller_invocation_id, request_id)).fetchone()
                    if current is None or current['content'] != row['content']:
                        return 'unknown'
                    if current['state'] != 'requested':
                        return current['state']
                    self.store.cancel(content['target'], db=db)
                    changed = db.execute("UPDATE agent_control_intents SET state='applied' WHERE caller=? AND request_id=? AND state='requested'",
                                         (caller_invocation_id, request_id)).rowcount
                    if changed != 1:
                        raise RuntimeError('control intent changed during cancellation')
                    result = 'applied'
            else:
                saved = content['service']
                if current_service['service_id'] != saved['service_id']:
                    return 'unknown'
                with self.store.transaction() as db:
                    applied = self.services.compare_and_resume(saved['service_id'], saved['generation'], db=db)
                    result = 'applied' if applied else 'superseded'
                    db.execute("UPDATE agent_control_intents SET state=? WHERE caller=? AND request_id=? AND state='requested'",
                               (result, caller_invocation_id, request_id))
            return result
        except (KeyError, ValueError, PermissionError, TypeError):
            return 'unknown'

    def pending(self, *, after=None, limit=100):
        """Page requested intents by stable caller and request ID."""
        if type(limit) is not int or not 1 <= limit <= 1000:
            raise ValueError('invalid pending intent limit')
        if after is None:
            after = ('', '')
        if (type(after) is not tuple or len(after) != 2
                or any(type(value) is not str for value in after)):
            raise ValueError('invalid pending intent cursor')
        with self.store.transaction(_read_only=True) as db:
            rows = db.execute("SELECT caller,request_id,content FROM agent_control_intents WHERE state='requested' "
                "AND (caller>? OR (caller=? AND request_id>?)) ORDER BY caller,request_id LIMIT ?",
                (after[0], after[0], after[1], limit)).fetchall()
        return [{'caller_invocation_id': row['caller'], 'request_id': row['request_id'],
                 'operation': json.loads(row['content'])['operation'], 'target': json.loads(row['content'])['target']}
                for row in rows]
