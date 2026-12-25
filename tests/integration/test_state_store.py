"""Card state updates against a real gRPC Firestore server."""

from concurrent.futures import ThreadPoolExecutor

import pytest

from conftest import feature_input
from core.features import ApplyResult, CardState
from pipeline.state_store import make_writer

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


def test_seed_loads_history(writer, unique):
    states = {}
    for i in range(450):
        states[f"card_{unique}{i}"] = CardState()
        states[f"card_{unique}{i}"].apply(feature_input(i))
    writer.seed(states)
    assert writer.load(f"card_{unique}0") == states[f"card_{unique}0"]
    assert writer.load(f"card_{unique}449") == states[f"card_{unique}449"]
