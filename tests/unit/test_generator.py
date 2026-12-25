import hashlib

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
import pytest

from core.schemas import Payment
from generator.history import FRAUD_SCENARIOS, HistoryConfig, generate_history, write_history

SMALL = HistoryConfig(seed=7, n_cards=300, n_payments=30_000)


@pytest.fixture(scope="module")
def history():
    return generate_history(SMALL)


def _digests(folder):
    return {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in folder.iterdir()}


def test_same_seed_gives_identical_files(tmp_path):
    write_history(SMALL, tmp_path / "a")
    write_history(SMALL, tmp_path / "b")
    assert _digests(tmp_path / "a") == _digests(tmp_path / "b")


def test_different_seed_gives_different_data(tmp_path, history):
    other, _, _ = generate_history(HistoryConfig(seed=8, n_cards=300, n_payments=30_000))
    assert not other["transaction_id"].equals(history[0]["transaction_id"])


def test_volume_period_and_fraud_rate(history):
    transactions, labels, _ = history
    assert len(transactions) == len(labels) == SMALL.n_payments
    assert transactions["transaction_id"].is_unique
    assert labels["is_fraud"].mean() == pytest.approx(0.005, abs=0.001)
    assert transactions["event_time"].is_monotonic_increasing
    assert transactions["event_time"].min() >= pd.Timestamp(SMALL.start)
    end = pd.Timestamp(SMALL.start) + pd.Timedelta(days=SMALL.days)
    assert transactions["event_time"].max() < end


def test_every_pattern_and_look_alike_is_present(history):
    _, labels, scenarios = history
    merged = labels.merge(scenarios, on="transaction_id")
    assert set(merged.loc[merged.is_fraud, "scenario"]) == set(FRAUD_SCENARIOS)
    assert {"travel", "large_purchase", "shopping_trip", "small_topups"} <= set(
        merged.loc[~merged.is_fraud, "scenario"]
    )


def test_labels_arrive_days_later_and_stay_out_of_payments(history):
    transactions, labels, _ = history
    delay = labels["label_time"] - transactions["event_time"]
    assert delay.min() >= pd.Timedelta(days=2)
    assert not {"is_fraud", "scenario", "label_time"} & set(transactions.columns)


def test_written_rows_match_the_payment_schema(tmp_path):
    write_history(SMALL, tmp_path)
    table = pq.read_table(tmp_path / "transactions.parquet")
    assert table.schema.names == list(Payment.model_fields)
    rows = table.take(np.arange(0, table.num_rows, 500)).to_pylist()
    for row in rows:
        Payment.model_validate(row)
