"""The API's Firestore and Pub/Sub code against a real gRPC server."""

import asyncio
import dataclasses
import time

import pytest

from api.publisher import PublishFailed, make_pubsub_publisher
from api.store import SavedDecision, StoreUnavailable, make_firestore_store
from conftest import T0
from core.features import CardState, FeatureInput
from core.names import CARDS
from core.schemas import Decision, ScoredEvent

from .conftest import PROJECT

pytestmark = pytest.mark.integration


@pytest.fixture
async def store():
    s = make_firestore_store(PROJECT, timeout_s=5, attempts=2)
    yield s
    s._client.close()


@pytest.fixture
def decision(make_payment, unique):
    payment = make_payment(int(unique, 16), card_id=f"card_{unique}")
    event = ScoredEvent(
        **payment.model_dump(),
        fraud_score=0.25,
        decision=Decision.REVIEW,
        model_version="m1",
        scored_at=T0,
    )
    return SavedDecision(payment.fingerprint(), event, ["new_country"])


async def test_unknown_card_and_transaction(store, unique):
    assert await store.load(f"card_{unique}", unique) == (CardState(), None)


async def test_reads_state_and_saved_decision(store, decision):
    state = CardState()
    state.apply(FeatureInput.from_payment(decision.event))
    card = decision.event.card_id
    await store._client.collection(CARDS).document(card).set({"state": state.to_bytes()})
    assert await store.save(decision) == decision
    assert await store.load(card, str(decision.event.transaction_id)) == (state, decision)


async def test_first_saved_decision_wins(store, decision):
    rivals = [dataclasses.replace(decision, reasons=[str(i)]) for i in range(8)]
    results = await asyncio.gather(*(store.save(r) for r in rivals))
    assert len({tuple(r.reasons) for r in results}) == 1


async def test_a_blocked_save_returns_the_decision_that_won(busy_firestore, decision):
    store = make_firestore_store(PROJECT, timeout_s=5, attempts=2)
    await store.save(decision)
    busy_firestore.busy = True
    rival = dataclasses.replace(decision, reasons=["rival"])
    assert await store.save(rival) == decision


async def test_a_blocked_save_with_no_winner_is_reported(busy_firestore, decision):
    store = make_firestore_store(PROJECT, timeout_s=5, attempts=2)
    busy_firestore.busy = True
    with pytest.raises(StoreUnavailable, match="Aborted"):
        await store.save(decision)


async def test_corrupt_state_is_reported_not_ignored(store, unique):
    await store._client.collection(CARDS).document(f"card_{unique}").set({"state": b"{}"})
    with pytest.raises(StoreUnavailable, match="unreadable"):
        await store.load(f"card_{unique}", unique)


async def test_unreachable_firestore_fails_fast(monkeypatch, decision):
    monkeypatch.setenv("FIRESTORE_EMULATOR_HOST", "localhost:1")
    store = make_firestore_store(PROJECT, timeout_s=0.2, attempts=2)
    started = time.perf_counter()
    with pytest.raises(StoreUnavailable):
        await store.load("card_x", "t")
    with pytest.raises(StoreUnavailable):
        await store.save(decision)
    with pytest.raises(StoreUnavailable):
        await store.check()
    assert time.perf_counter() - started < 3


async def test_publish_delivers_the_whole_event(pubsub_pair, decision):
    topic, _, pull = pubsub_pair
    publisher = make_pubsub_publisher(PROJECT, topic, timeout_s=5)
    await publisher.check()
    await publisher.publish(decision.event)
    (data,) = pull(1)
    assert ScoredEvent.model_validate_json(data) == decision.event


async def test_publish_to_a_missing_topic_fails(decision, unique):
    publisher = make_pubsub_publisher(PROJECT, f"missing-{unique}", timeout_s=2)
    with pytest.raises(PublishFailed):
        await publisher.publish(decision.event)
    with pytest.raises(PublishFailed):
        await publisher.check()


async def test_unreachable_pubsub_fails_within_the_timeout(monkeypatch, decision):
    monkeypatch.setenv("PUBSUB_EMULATOR_HOST", "localhost:1")
    publisher = make_pubsub_publisher(PROJECT, "t", timeout_s=0.5)
    started = time.perf_counter()
    with pytest.raises(PublishFailed):
        await publisher.publish(decision.event)
    assert time.perf_counter() - started < 3
