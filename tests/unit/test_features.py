from hypothesis import given, settings
from hypothesis import strategies as st

from conftest import T0_MS, feature_input
from core.features import (
    FEATURE_NAMES,
    MAX_GAP_MINUTES,
    RETENTION_MINUTES,
    ApplyResult,
    CardState,
    compute_features,
    vectorize,
)


def state_of(*events) -> CardState:
    state = CardState()
    for e in events:
        state.apply(e)
    return state


def test_first_payment_is_neutral():
    f = compute_features(CardState(), feature_input(country="US"))
    assert f["count_24h"] == 0
    assert f["amount_vs_avg"] == 1.0
    assert f["is_new_country"] == 0.0
    assert f["minutes_since_prev"] == MAX_GAP_MINUTES


def test_windows_amounts_and_gap():
    state = state_of(
        feature_input(1, minute=-23 * 60, merchant_id="a"),
        feature_input(2, minute=-59, merchant_id="b"),
        feature_input(3, minute=-9, merchant_id="c"),
        feature_input(4, minute=0, merchant_id="c"),
    )
    f = compute_features(state, feature_input(5, minute=0.5, amount_minor=30_000, country="US"))
    assert (f["count_10m"], f["count_1h"], f["count_24h"]) == (2, 3, 4)
    assert (f["amount_10m"], f["amount_1h"], f["amount_24h"]) == (200, 300, 400)
    assert f["distinct_merchants_1h"] == 2
    assert f["amount_vs_avg"] == 3.0
    assert f["minutes_since_prev"] == 0.5
    assert f["is_new_country"] == 1.0


def test_window_edges_are_whole_minutes():
    state = state_of(feature_input(1, minute=0))
    assert compute_features(state, feature_input(2, minute=9.99))["count_10m"] == 1
    assert compute_features(state, feature_input(2, minute=10))["count_10m"] == 0
    assert compute_features(state, feature_input(2, minute=1439.99))["count_24h"] == 1
    assert compute_features(state, feature_input(2, minute=1440))["count_24h"] == 0


def test_windows_empty_out_while_a_card_is_quiet():
    """Nothing was written to state in between, yet the count is right."""
    state = state_of(feature_input(1), feature_input(2, minute=1))
    assert compute_features(state, feature_input(3, minute=2))["count_10m"] == 2
    assert compute_features(state, feature_input(3, minute=60 * 30))["count_24h"] == 0


def test_later_buckets_are_ignored():
    state = state_of(feature_input(1), feature_input(2, minute=5))
    f = compute_features(state, feature_input(3, minute=1))
    assert f["count_10m"] == 1
    assert f["minutes_since_prev"] == 0


def test_computing_features_does_not_change_state():
    state = state_of(feature_input(1), feature_input(2, minute=-30))
    before = state.to_bytes()
    compute_features(state, feature_input(3, minute=5000))
    assert state.to_bytes() == before


def test_applying_twice_counts_once():
    state = state_of(feature_input(1))
    before = state.to_bytes()
    assert state.apply(feature_input(1)) is ApplyResult.DUPLICATE
    assert state.to_bytes() == before


def test_very_old_event_cannot_be_counted_twice():
    """Once an ID has been forgotten, its event is too old to be accepted again."""
    old = feature_input(1)
    state = state_of(old, feature_input(2, minute=RETENTION_MINUTES + 1))
    assert "t1" not in state.recent_ids
    assert state.apply(old) is ApplyResult.EXPIRED
    assert state.total_count == 2


def test_state_stays_small():
    state = CardState()
    for i in range(5000):
        state.apply(feature_input(i, minute=i, merchant_id=f"m{i}"))
    assert len(state.buckets) == len(state.recent_ids) == RETENTION_MINUTES + 1
    assert len(state.to_bytes()) < 200_000  # Firestore allows 1 MiB


def test_vector_order_matches_names():
    f = compute_features(CardState(), feature_input(channel="atm", merchant_category="cash"))
    vector = dict(zip(FEATURE_NAMES, vectorize(f), strict=True))
    assert vector["channel_atm"] == vector["category_cash"] == 1.0
    assert sum(v for k, v in vector.items() if k.startswith(("channel_", "category_"))) == 2.0


events = st.lists(
    st.builds(
        feature_input,
        n=st.integers(0, 30),
        minute=st.floats(0, RETENTION_MINUTES - 1),
        amount_minor=st.integers(1, 10_000_000),
        merchant_id=st.sampled_from("abcdef"),
        country=st.sampled_from(["IN", "US"]),
    ),
    max_size=40,
    unique_by=lambda e: e.transaction_id,
)


@settings(max_examples=200, deadline=None)
@given(events=events, data=st.data())
def test_arrival_order_and_repeats_do_not_matter(events, data):
    repeats = data.draw(st.lists(st.sampled_from(events), max_size=10)) if events else []
    shuffled = data.draw(st.permutations(events + repeats))
    assert state_of(*shuffled).to_bytes() == state_of(*events).to_bytes()


@settings(max_examples=100, deadline=None)
@given(events=events)
def test_state_survives_storage(events):
    state = state_of(*events)
    assert CardState.from_bytes(state.to_bytes()) == state
    probe = feature_input(99, event_ms=T0_MS + 3_600_000)
    assert compute_features(CardState.from_bytes(state.to_bytes()), probe) == compute_features(
        state, probe
    )
