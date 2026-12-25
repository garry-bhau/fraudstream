"""Proof that training features never see the payment being scored or anything after it."""

import numpy as np
import pandas as pd
import pytest

from core.features import FEATURE_NAMES, MAX_GAP_MINUTES
from generator.history import HistoryConfig, generate_history, write_history
from training.backfill import build_features, read_transactions

FEATURES = list(FEATURE_NAMES)


@pytest.fixture(scope="module")
def frame(tmp_path_factory):
    out = tmp_path_factory.mktemp("history")
    write_history(HistoryConfig(seed=3, n_cards=40, n_payments=8_000), out)
    return read_transactions(out / "transactions.parquet")


@pytest.fixture(scope="module")
def features(frame):
    return build_features(frame)[0]


def by_hand(past: pd.DataFrame, row: pd.Series) -> dict[str, float]:
    """The features written a second way, straight from raw rows, with no shared code."""
    minute = row.event_ms // 60_000
    age = minute - past.event_ms // 60_000
    out = {}
    for name, minutes in (("10m", 10), ("1h", 60), ("24h", 1440)):
        window = past[age < minutes]
        out[f"count_{name}"] = len(window)
        out[f"amount_{name}"] = window.amount_minor.sum() / 100
    out["distinct_merchants_1h"] = past[age < 60].merchant_id.nunique()
    has_past = len(past) > 0
    out["amount_vs_avg"] = row.amount_minor / past.amount_minor.mean() if has_past else 1.0
    gap = (row.event_ms - past.event_ms.max()) / 60_000 if has_past else MAX_GAP_MINUTES
    out["minutes_since_prev"] = min(gap, MAX_GAP_MINUTES)
    out["is_new_country"] = float(has_past and row.country not in set(past.country))
    out["hour_of_day"] = pd.Timestamp(row.event_ms, unit="ms").hour
    return out


def test_features_equal_a_recount_of_strictly_earlier_payments(frame, features):
    rng = np.random.default_rng(0)
    bursts = features.index[features.count_10m >= 3][:100]
    for i in {*rng.integers(0, len(frame), 400).tolist(), *bursts.tolist()}:
        row = frame.loc[i]
        past = frame.iloc[:i]
        past = past[past.card_id == row.card_id]
        for name, expected in by_hand(past, row).items():
            assert features.at[i, name] == pytest.approx(expected, rel=1e-5), (i, name)


def test_changing_the_future_does_not_change_the_past(frame, features):
    cut = len(frame) // 2
    altered = frame.copy()
    altered.loc[cut:, "amount_minor"] *= 1000
    altered.loc[cut:, ["merchant_id", "country"]] = ["m_future", "ZZ"]
    changed = build_features(altered)[0]
    pd.testing.assert_frame_equal(changed.iloc[:cut], features.iloc[:cut])
    # The change is large enough to be seen, so the check above means something.
    assert not changed.iloc[cut:][FEATURES].equals(features.iloc[cut:][FEATURES])


def test_a_payment_does_not_see_its_own_amount_in_the_windows(frame, features):
    i = int(features.index[features.count_1h >= 1][0])
    altered = frame.copy()
    altered.loc[i, "amount_minor"] *= 7
    changed = build_features(altered.iloc[: i + 1])[0].loc[i]
    windows = ["amount_10m", "amount_1h", "amount_24h", "count_1h"]
    assert changed[windows].tolist() == features.loc[i, windows].tolist()
    assert changed["amount_vs_avg"] == pytest.approx(7 * features.at[i, "amount_vs_avg"], rel=1e-5)


def test_labels_and_scenarios_are_not_features(features):
    assert set(features.columns) == {"transaction_id", "card_id", "event_ms", *FEATURES}
    _, labels, scenarios = generate_history(HistoryConfig(n_cards=5, n_payments=300))
    forbidden = (set(labels.columns) | set(scenarios.columns)) - {"transaction_id"}
    assert not forbidden & set(FEATURES)
