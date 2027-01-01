"""Writes card state to Firestore."""

from __future__ import annotations

import random
import time
from typing import Any

from google.api_core.exceptions import Aborted, AlreadyExists, FailedPrecondition, NotFound
from google.cloud import firestore

from core.features import ApplyResult, CardState, FeatureInput
from core.names import CARDS
from core.schemas import from_ms

# What Firestore answers when another worker changed the card first.
CONFLICTS = (Aborted, AlreadyExists, FailedPrecondition, NotFound)
MAX_ATTEMPTS = 10
FIRST_PAUSE_S = 0.05
LONGEST_PAUSE_S = 0.8


class CardBusy(Exception):
    """Other workers kept changing the card. Nothing was written, so trying again is safe.

    Not a ValueError: the pipeline takes that to mean the stored document is corrupt.
    """


def card_document(state: CardState) -> dict[str, Any]:
    return {
        "state": state.to_bytes(),
        "last_event_time": from_ms(state.last_event_ms),
        "updated_at": firestore.SERVER_TIMESTAMP,
    }


class CardStateWriter:
    def __init__(self, client: Any) -> None:
        self._client = client

    def apply(self, card_id: str, x: FeatureInput) -> ApplyResult:
        """Add a payment to its card in one atomic write. Safe to call again after a failure.

        The write succeeds only if the card is unchanged since it was read. A transaction would
        lock the card instead, and workers holding the same lock block each other.
        """
        ref = self._client.collection(CARDS).document(card_id)
        for attempt in range(MAX_ATTEMPTS):
            snapshot = ref.get()
            state = CardState.from_bytes(snapshot.get("state")) if snapshot.exists else CardState()
            result = state.apply(x)
            if result is not ApplyResult.APPLIED:
                return result
            try:
                if snapshot.exists:
                    unchanged = self._client.write_option(last_update_time=snapshot.update_time)
                    ref.update(card_document(state), option=unchanged)
                else:
                    ref.create(card_document(state))
                return result
            except CONFLICTS as error:
                conflict = error
            # A random pause, so that workers which collided don't collide again.
            time.sleep(random.uniform(0, min(FIRST_PAUSE_S * 2**attempt, LONGEST_PAUSE_S)))
        raise CardBusy(f"{card_id}: gave up after {MAX_ATTEMPTS} attempts") from conflict

    def load(self, card_id: str) -> CardState:
        snapshot = self._client.collection(CARDS).document(card_id).get()
        return CardState.from_bytes(snapshot.get("state")) if snapshot.exists else CardState()

    def seed(self, states: dict[str, CardState], batch_size: int = 200) -> None:
        """Bulk-load the state that history left behind."""
        items = list(states.items())
        for start in range(0, len(items), batch_size):
            batch = self._client.batch()
            for card_id, state in items[start : start + batch_size]:
                batch.set(self._client.collection(CARDS).document(card_id), card_document(state))
            batch.commit()


def make_writer(project: str) -> CardStateWriter:
    return CardStateWriter(firestore.Client(project=project))
