"""Native acceptance must reject receipts from another execution attempt."""
import copy
import importlib.util
from pathlib import Path
from types import SimpleNamespace
import unittest

spec = importlib.util.spec_from_file_location('group_cleanup_verifier',
    Path(__file__).resolve().parents[1] / 'scripts/verify_agent_control.py')
verifier = importlib.util.module_from_spec(spec)
spec.loader.exec_module(verifier)


class GroupCleanupEvidenceTests(unittest.TestCase):
    def evidence(self, mutate=None):
        identity = dict(invocation_id='child', deadline=100.0, execution_id='agent:child',
                        lease_id='lease', attempt=2, fence=3, effect_id='runtime:child', operation_id='op')
        operation = dict(identity, state='cleaned', receipt=dict(identity, tree_cleanup='confirmed', authentication='PRIVATE'))
        row = dict(invocation_id='child', deadline=100.0,
                   command=dict(execution_id='agent:child', deadline_at=100.0))
        effect = SimpleNamespace(**{k: v for k, v in identity.items()
                                    if k in ('execution_id', 'lease_id', 'attempt', 'fence', 'effect_id')}, state='committed')
        execution = SimpleNamespace(execution_id='agent:child', attempt=2, fence=3, state='succeeded')
        operations = [operation]
        if mutate:
            mutate(row, operation, effect, execution, operations)
        app = SimpleNamespace(native_ownership=SimpleNamespace(for_invocation=lambda _: operations),
                              runtime=SimpleNamespace(kernel=SimpleNamespace(get_effect=lambda _: effect, get=lambda _: execution)))
        return verifier.group_native_cleanup_evidence(app, [row])

    def test_exact_receipt_passes_and_private_capability_is_not_exported(self):
        result = self.evidence()
        self.assertTrue(result['all_valid'])
        self.assertNotIn('PRIVATE', str(result))
        self.assertNotIn('authentication', str(result))

    def test_each_receipt_identity_mismatch_is_rejected(self):
        for key in ('invocation_id', 'deadline', 'execution_id', 'lease_id', 'attempt', 'fence', 'effect_id', 'operation_id'):
            with self.subTest(key=key):
                self.assertFalse(self.evidence(lambda r, o, e, x, ops: o['receipt'].__setitem__(key, 'other'))['all_valid'])

    def test_boolean_attempt_cannot_match_integer_attempt(self):
        def mutate(row, operation, effect, execution, operations):
            effect.attempt = execution.attempt = operation['attempt'] = 1
            operation['receipt']['attempt'] = True
        self.assertFalse(self.evidence(mutate)['all_valid'])

    def test_missing_duplicate_unclean_and_wrong_attempt_are_rejected(self):
        mutations = [lambda r, o, e, x, ops: ops.clear(),
                     lambda r, o, e, x, ops: ops.append(copy.deepcopy(o)),
                     lambda r, o, e, x, ops: o.__setitem__('state', 'running'),
                     lambda r, o, e, x, ops: o['receipt'].__setitem__('tree_cleanup', 'unknown'),
                     lambda r, o, e, x, ops: setattr(x, 'attempt', 4),
                     lambda r, o, e, x, ops: r['command'].__setitem__('deadline_at', 101),
                     lambda r, o, e, x, ops: setattr(e, 'state', 'prepared')]
        for mutation in mutations:
            with self.subTest(mutation=mutation):
                self.assertFalse(self.evidence(mutation)['all_valid'])
