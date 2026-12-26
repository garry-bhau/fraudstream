"""Card state updates against a real gRPC Firestore server."""

from concurrent.futures import ThreadPoolExecutor

import pytest

from conftest import T0, feature_input, payment_dict
from core.features import ApplyResult, CardState
from core.schemas import Decision, ScoredEvent
from pipeline.state_store import CardBusy, make_writer
from pipeline.transforms import UpdateCardState

from .conftest import PROJECT

pytestmark = pytest.mark.integration


@pytest.fixture
def writer():
    return make_writer(PROJECT)


def test_apply_creates_updates_and_ignores_repeats(writer, unique):
    card = f"card_{unique}"
    assert writer.apply(card, feature_input(1)) is ApplyResult.APPLIED
    assert writer.apply(card, feature_input(2, minute=1)) is ApplyResult.APPLIED
    assert writer.apply(card, feature_input(1)) is ApplyResult.DUPLICATE
    expected = CardState()
    expected.apply(feature_input(1))
    expected.apply(feature_input(2, minute=1))
    assert writer.load(card) == expected


def test_simultaneous_updates_to_one_card_are_all_kept(writer, unique):
    card = f"card_{unique}"
    with ThreadPoolExecutor(4) as pool:
        results = list(pool.map(lambda n: writer.apply(card, feature_input(n % 12)), range(24)))
    assert results.count(ApplyResult.APPLIED) == 12
    assert writer.load(card).total_count == 12


def test_a_busy_card_is_retried_and_never_mistaken_for_a_corrupt_one(busy_firestore):
    """Calling it corrupt would store the payment's row but never count the payment."""
    event = ScoredEvent(
        **payment_dict(1), fraud_score=0.1, decision=Decision.APPROVE, model_version="m1",
        scored_at=T0,
    )  # fmt: skip
    step = UpdateCardState(lambda: make_writer(PROJECT))
    step.setup()

    busy_firestore.busy = True
    with pytest.raises(CardBusy):  # fails the bundle, so Beam runs it again
        list(step.process(event.model_dump_json()))

    busy_firestore.busy = False
    (row,) = step.process(event.model_dump_json())
    assert row["state_result"] == "applied"
    assert make_writer(PROJECT).load(event.card_id).total_count == 1


def test_seed_loads_history(writer, unique):
    states = {}
    for i in range(450):
        states[f"card_{unique}{i}"] = CardState()
        states[f"card_{unique}{i}"].apply(feature_input(i))
    writer.seed(states)
    assert writer.load(f"card_{unique}0") == states[f"card_{unique}0"]
    assert writer.load(f"card_{unique}449") == states[f"card_{unique}449"]
