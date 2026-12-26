"""Card state and saved decisions in Firestore."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Protocol

from google.api_core.exceptions import (
    Aborted,
    AlreadyExists,
    DeadlineExceeded,
    GoogleAPICallError,
    RetryError,
)
from google.cloud import firestore

from core.features import CardState
from core.names import CARDS, DECISIONS
from core.schemas import ScoredEvent

# A repeated request returns the first decision for this long. Firestore's TTL policy then
# deletes the record.
DECISION_TTL = timedelta(days=7)


class StoreUnavailable(Exception):
    """Card state could not be read or a decision could not be saved."""


@dataclass(frozen=True)
class SavedDecision:
    fingerprint: str
    event: ScoredEvent
    reasons: list[str]


class DecisionStore(Protocol):
    async def load(
        self, card_id: str, transaction_id: str
    ) -> tuple[CardState, SavedDecision | None]: ...

    async def save(self, decision: SavedDecision) -> SavedDecision:
        """Save a decision, or return the one already saved for this transaction."""

    async def check(self) -> None: ...


class FirestoreStore:
    def __init__(self, client: Any, timeout_s: float, attempts: int) -> None:
        self._client = client
        self._timeout_s = timeout_s
        self._attempts = attempts

    async def load(
        self, card_id: str, transaction_id: str
    ) -> tuple[CardState, SavedDecision | None]:
        card_ref = self._client.collection(CARDS).document(card_id)
        decision_ref = self._client.collection(DECISIONS).document(transaction_id)

        async def read() -> dict[str, Any]:
            # One round trip for both documents.
            snapshots = self._client.get_all(
                [card_ref, decision_ref], retry=None, timeout=self._timeout_s
            )
            return {s.reference.path: s async for s in snapshots}

        found = await self._with_retries(read)
        card, decision = found[card_ref.path], found[decision_ref.path]
        try:
            state = CardState.from_bytes(card.get("state")) if card.exists else CardState()
            return state, _decode(decision.to_dict()) if decision.exists else None
        except (ValueError, KeyError, TypeError) as error:
            raise StoreUnavailable(f"unreadable document: {error}") from error

    async def save(self, decision: SavedDecision) -> SavedDecision:
        ref = self._client.collection(DECISIONS).document(str(decision.event.transaction_id))
        document = {
            "fingerprint": decision.fingerprint,
            "event": decision.event.model_dump_json(),
            "reasons": decision.reasons,
            "expire_at": decision.event.scored_at + DECISION_TTL,
        }

        async def create() -> None:
            await ref.create(document, retry=None, timeout=self._timeout_s)

        async def read() -> Any:
            return await ref.get(retry=None, timeout=self._timeout_s)

        failure: Exception | None = None
        for _ in range(self._attempts):
            try:
                async with asyncio.timeout(self._timeout_s):
                    await create()
                return decision
            except (AlreadyExists, Aborted, DeadlineExceeded, TimeoutError) as error:
                # Another request for this payment won or is blocking us, or our own write did
                # succeed. Use the saved decision if there is one.
                failure = error
                saved = await self._with_retries(read)
                if saved.exists:
                    return _decode(saved.to_dict())
            except (GoogleAPICallError, RetryError) as error:
                failure = error
        raise StoreUnavailable(f"{type(failure).__name__}: {failure}") from failure

    async def check(self) -> None:
        async def read() -> None:
            await (
                self._client.collection(CARDS)
                .document("readiness")
                .get(retry=None, timeout=self._timeout_s)
            )

        await self._with_retries(read)

    async def _with_retries[T](self, call: Callable[[], Awaitable[T]]) -> T:
        for attempt in range(1, self._attempts + 1):
            try:
                # The gRPC timeout does not cover connecting, so bound the whole call.
                async with asyncio.timeout(self._timeout_s):
                    return await call()
            except (GoogleAPICallError, RetryError, TimeoutError) as error:
                if attempt == self._attempts:
                    raise StoreUnavailable(f"{type(error).__name__}: {error}") from error
        raise AssertionError("unreachable")


def _decode(document: dict[str, Any]) -> SavedDecision:
    return SavedDecision(
        fingerprint=document["fingerprint"],
        event=ScoredEvent.model_validate_json(document["event"]),
        reasons=list(document["reasons"]),
    )


def make_firestore_store(project: str, timeout_s: float, attempts: int) -> FirestoreStore:
    return FirestoreStore(firestore.AsyncClient(project=project), timeout_s, attempts)
