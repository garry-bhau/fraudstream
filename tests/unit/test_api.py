"""API behaviour with in-memory dependencies that can be switched off."""

import asyncio
from datetime import timedelta
from uuid import UUID

import pytest
from fastapi.testclient import TestClient

from api.app import create_app
from api.publisher import PublishFailed
from api.service import ScoringService
from api.store import StoreUnavailable
from conftest import T0, payment_dict
from core.features import CardState, FeatureInput
from core.model import Scored
from core.schemas import Decision, Payment


class StubModel:
    """Blocks a card's fourth payment in ten minutes, so results depend on state."""

    version = "stub-1"

    def score(self, features):
        if features["count_10m"] >= 3:
            return Scored(0.9, Decision.BLOCK, ["many_payments_10m"])
        return Scored(0.01, Decision.APPROVE, [])


class MemoryStore:
    def __init__(self):
        self.states, self.decisions = {}, {}
        self.fail_load = self.fail_save = False

    async def load(self, card_id, transaction_id):
        if self.fail_load:
            raise StoreUnavailable("down")
        await asyncio.sleep(0)
        return self.states.get(card_id, CardState()), self.decisions.get(transaction_id)

    async def save(self, decision):
        if self.fail_save:
            raise StoreUnavailable("down")
        return self.decisions.setdefault(str(decision.event.transaction_id), decision)

    async def check(self):
        if self.fail_load:
            raise StoreUnavailable("down")


class MemoryPublisher:
    def __init__(self):
        self.events, self.fail = [], False

    async def publish(self, event):
        if self.fail:
            raise PublishFailed("down")
        self.events.append(event)

    async def check(self):
        if self.fail:
            raise PublishFailed("down")


@pytest.fixture
def service():
    now = {"t": T0}
    s = ScoringService(StubModel(), MemoryStore(), MemoryPublisher(), clock=lambda: now["t"])
    s.now = now
    return s


@pytest.fixture
def client(service):
    with TestClient(create_app(lambda: service)) as c:
        yield c


def make_card_busy(service, n=3):
    state = service.store.states.setdefault("card_000001", CardState())
    for i in range(100, 100 + n):
        payment = Payment.model_validate(payment_dict(i))
        state.apply(FeatureInput.from_payment(payment))


def test_success_returns_and_publishes_the_decision(client, service):
    r = client.post("/v1/score", json=payment_dict())
    assert r.status_code == 200
    assert r.json() == {
        "transaction_id": str(UUID(int=1)),
        "fraud_score": 0.01,
        "decision": "approve",
        "reasons": [],
        "model_version": "stub-1",
        "scored_at": "2026-09-01T12:00:00Z",
    }
    (event,) = service.publisher.events
    assert event.decision is Decision.APPROVE
    assert event.amount_minor == 25_000
    assert event.model_version == "stub-1"


def test_card_state_drives_the_decision(client, service):
    make_card_busy(service)
    body = client.post("/v1/score", json=payment_dict()).json()
    assert body["decision"] == "block"
    assert body["reasons"] == ["many_payments_10m"]


def test_repeat_returns_the_original_decision(client, service):
    first = client.post("/v1/score", json=payment_dict()).json()
    make_card_busy(service)  # scored afresh, this would now be blocked
    service.now["t"] = T0 + timedelta(minutes=1)
    repeat = client.post("/v1/score", json=payment_dict())
    assert repeat.status_code == 200
    assert repeat.json() == first


def test_same_id_for_a_different_payment_is_refused(client, service):
    client.post("/v1/score", json=payment_dict())
    r = client.post("/v1/score", json=payment_dict(amount="99999.00"))
    assert r.status_code == 409
    assert len(service.publisher.events) == 1


async def test_simultaneous_repeats_agree(service, make_payment):
    results = await asyncio.gather(*(service.score(make_payment()) for _ in range(20)))
    assert len({r.event.model_dump_json() for r in results}) == 1


@pytest.mark.parametrize(
    "change",
    [{"amount": -1}, {"currency": "USD"}, {"is_fraud": True}, {"event_time": "yesterday"}],
)
def test_bad_input_is_refused_and_not_published(client, service, change):
    assert client.post("/v1/score", json=payment_dict(**change)).status_code == 422
    assert service.publisher.events == []


def test_future_payment_is_refused(client, service):
    soon = payment_dict(1, event_time=(T0 + timedelta(minutes=4)).isoformat())
    later = payment_dict(2, event_time=(T0 + timedelta(minutes=6)).isoformat())
    assert client.post("/v1/score", json=soon).status_code == 200
    assert client.post("/v1/score", json=later).status_code == 422
    assert len(service.publisher.events) == 1


@pytest.mark.parametrize("failure", ["fail_load", "fail_save"])
def test_firestore_failure_means_review_never_approve(client, service, failure):
    setattr(service.store, failure, True)
    r = client.post("/v1/score", json=payment_dict())
    assert r.status_code == 200
    assert r.json()["decision"] == "review"
    assert r.json()["fraud_score"] is None
    assert r.json()["reasons"] == ["card_state_unavailable"]
    assert service.publisher.events[0].decision is Decision.REVIEW


def test_publish_failure_is_an_error_and_the_retry_succeeds(client, service):
    service.publisher.fail = True
    r = client.post("/v1/score", json=payment_dict())
    assert r.status_code == 503
    assert r.headers["Retry-After"] == "1"

    service.publisher.fail = False
    make_card_busy(service)
    r = client.post("/v1/score", json=payment_dict())
    assert r.status_code == 200
    assert r.json()["decision"] == "approve"  # the decision made on the first attempt
    assert len(service.publisher.events) == 1


def test_health_and_ready(client, service):
    assert client.get("/health").json() == {"status": "ok"}
    r = client.get("/ready")
    assert (r.status_code, r.json()["model"]) == (200, "stub-1")

    service.store.fail_load = True
    r = client.get("/ready")
    assert r.status_code == 503
    assert r.json() == {"model": "stub-1", "firestore": "unavailable", "pubsub": "ok"}
    assert client.get("/health").status_code == 200


def test_service_does_not_start_without_a_model(monkeypatch, tmp_path):
    monkeypatch.setenv("GOOGLE_CLOUD_PROJECT", "p")
    monkeypatch.setenv("MODEL_DIR", str(tmp_path))
    with pytest.raises(FileNotFoundError), TestClient(create_app()):
        pass
