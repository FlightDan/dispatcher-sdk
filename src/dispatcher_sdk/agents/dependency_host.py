"""Synchronous host-owned dependency delivery.

The host must hold its exclusive OS lock and serialize this call with closing.
The epoch must already have committed under that same lock. No SDK operation
occurs inside an Agent control-store transaction.
"""
from __future__ import annotations

from . import dependency_delivery as delivery
from .dependency_consumer import consume_target


class DependencyDeliveryAttemptError(RuntimeError):
    """Identify a failed claimed receipt while retaining its original cause."""

    def __init__(self, event_id, scope, stage, cause):
        self.event_id = event_id
        self.scope = scope
        self.stage = stage
        identity = (f'event {event_id!r}, scope {scope!r}' if event_id is not None
                    else 'unknown event and scope')
        outcome = ' (claim outcome unknown)' if stage == 'claim' else ''
        super().__init__(
            f'dependency delivery {stage} failed for {identity}{outcome}: '
            f'{type(cause).__name__}'
        )


def deliver_one(app, *, owner, epoch, lease_seconds=30.0):
    """Claim, consume and reconcile one delivery, then acknowledge it.

    Committed receipts and successor intents remain authoritative on failure.
    A claim commit response may be unknown; inspect durable state before retry.
    A subsequent lease can replay committed consumption without replanning it.
    """
    claim = None
    try:
        with app.store.transaction(_read_only=True) as db:
            if delivery._empty_delivery_poll(db, owner, expected_epoch=epoch,
                                            lease_seconds=lease_seconds):
                return None
        with app.store.transaction() as db:
            claim = delivery.claim_next_delivery(db, owner, expected_epoch=epoch,
                                                 lease_seconds=lease_seconds)
    except Exception as exc:
        event_id, scope = (claim[0], claim[1]) if claim is not None else (None, None)
        raise DependencyDeliveryAttemptError(event_id, scope, 'claim', exc) from exc
    if claim is None:
        return None
    event_id, scope, token = claim
    stage = 'consume'
    try:
        result = consume_target(app, event_id, scope, owner, token, epoch=epoch)
        node = result['outcome']['node']
        if node is not None:
            stage = 'submit'
            # Stable SDK command identity allows an existing intent to reconcile.
            app._submit(app.store.get(node['invocation_id']))
        stage = 'acknowledge'
        with app.store.transaction() as db:
            delivery.acknowledge_delivery(db, event_id, scope, owner, token, expected_epoch=epoch)
    except Exception as exc:
        raise DependencyDeliveryAttemptError(event_id, scope, stage, exc) from exc
    return {'event_id': event_id, 'scope': scope, **result}
