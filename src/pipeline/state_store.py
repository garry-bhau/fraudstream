"""Writes card state to Firestore."""

from __future__ import annotations

from typing import Any

from google.cloud import firestore

from core.features import ApplyResult, CardState, FeatureInput
from core.names import CARDS
from core.schemas import from_ms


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
        """Add a payment to its card in one transaction. Safe to call again after a failure."""
        ref = self._client.collection(CARDS).document(card_id)

        @firestore.transactional
        def update(transaction: Any) -> ApplyResult:
            snapshot = ref.get(transaction=transaction)
            state = CardState.from_bytes(snapshot.get("state")) if snapshot.exists else CardState()
            result = state.apply(x)
            if result is ApplyResult.APPLIED:
                transaction.set(ref, card_document(state))
            return result

        result: ApplyResult = update(self._client.transaction(max_attempts=10))
        return result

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
