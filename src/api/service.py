"""How a payment is decided, independent of HTTP and Google Cloud."""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from api.publisher import EventPublisher
from api.store import DecisionStore, SavedDecision, StoreUnavailable
from core.features import FeatureInput, compute_features
from core.model import FraudModel
from core.schemas import Decision, Payment, ScoredEvent

log = logging.getLogger("fraudstream.api")

# A payment far in the future would push genuine recent activity out of the card's state.
MAX_CLOCK_SKEW = timedelta(minutes=5)
STATE_UNAVAILABLE = "card_state_unavailable"


class TransactionConflict(Exception):
    """The transaction ID was already used for a different payment."""


class EventInFuture(Exception):
    """The payment's event time is ahead of the server clock."""


@dataclass
class ScoringService:
    model: FraudModel
    store: DecisionStore
    publisher: EventPublisher
    clock: Callable[[], datetime] = lambda: datetime.now(UTC)

    async def score(self, payment: Payment) -> SavedDecision:
        """Decide a payment. Returns only after the decision has reached Pub/Sub."""
        now = self.clock()
        if payment.event_time > now + MAX_CLOCK_SKEW:
            raise EventInFuture
        decision = await self._decide(payment, now)
        # A repeat is published again. The first attempt may have failed at this step, and
        # the pipeline removes duplicates anyway.
        await self.publisher.publish(decision.event)
        return decision

    async def _decide(self, payment: Payment, now: datetime) -> SavedDecision:
        fingerprint = payment.fingerprint()
        try:
            state, saved = await self.store.load(payment.card_id, str(payment.transaction_id))
            if saved is None:
                scored = self.model.score(
                    compute_features(state, FeatureInput.from_payment(payment))
                )
                event = self._event(payment, scored.decision, scored.fraud_score, now)
                saved = await self.store.save(SavedDecision(fingerprint, event, scored.reasons))
        except StoreUnavailable as error:
            log.error("card state unavailable, sending to review: %s", error)
            event = self._event(payment, Decision.REVIEW, None, now)
            return SavedDecision(fingerprint, event, [STATE_UNAVAILABLE])
        if saved.fingerprint != fingerprint:
            raise TransactionConflict
        return saved

    def _event(
        self, payment: Payment, decision: Decision, score: float | None, now: datetime
    ) -> ScoredEvent:
        return ScoredEvent(
            **payment.model_dump(),
            fraud_score=score,
            decision=decision,
            model_version=self.model.version,
            scored_at=now,
        )
