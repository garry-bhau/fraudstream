"""The same payments get the same features live and in training.

Each payment goes through the real API service, Pub/Sub, and the pipeline's state update,
with Firestore in between. The features the model saw are compared with the backfill's.
"""

from datetime import timedelta

import numpy as np
import pyarrow.parquet as pq
import pytest

from api.publisher import make_pubsub_publisher
from api.service import ScoringService
from api.store import make_firestore_store
from core.features import FEATURE_NAMES, vectorize
from core.model import Scored
from core.schemas import Decision, Payment
from generator.history import HistoryConfig, write_history
from pipeline.state_store import make_writer
from pipeline.transforms import ParseEvent, UpdateCardState
from training.backfill import build_features, read_transactions

from .conftest import PROJECT

pytestmark = pytest.mark.integration


class RecordingModel:
    version = "recording"

    def __init__(self):
        self.seen = []

    def score(self, features):
        self.seen.append(vectorize(features))
        return Scored(0.0, Decision.APPROVE, [])


async def test_live_features_equal_backfill_features(tmp_path, pubsub_pair, unique):
    cfg = HistoryConfig(seed=11, n_cards=6, n_payments=600, fraud_rate=0.05)
    write_history(cfg, tmp_path)
    frame = read_transactions(tmp_path / "transactions.parquet")
    expected, states = build_features(frame)
    rows = pq.read_table(tmp_path / "transactions.parquet").to_pylist()
    by_id = {r["transaction_id"]: r for r in rows}

    topic, _, pull = pubsub_pair
    now = {}
    service = ScoringService(
        RecordingModel(),
        make_firestore_store(PROJECT, timeout_s=5, attempts=2),
        make_pubsub_publisher(PROJECT, topic, timeout_s=5),
        clock=lambda: now["t"],
    )
    parse, update = ParseEvent(), UpdateCardState(lambda: make_writer(PROJECT))
    update.setup()

    def card(card_id):  # new cards for each run, in case the emulator is shared
        return f"card_{unique}{card_id[-1]}"

    for transaction_id in frame["transaction_id"]:
        row = by_id[transaction_id]
        payment = Payment.model_validate(row | {"card_id": card(row["card_id"])})
        now["t"] = payment.event_time + timedelta(milliseconds=50)
        await service.score(payment)
        (message,) = pull(1)
        ((_, event),) = parse.process(message)
        (stored,) = update.process(event)
        assert stored["state_result"] == "applied"

    live = np.array(service.model.seen, dtype=np.float32)
    np.testing.assert_array_equal(live, expected[list(FEATURE_NAMES)].to_numpy())
    assert (live[:, FEATURE_NAMES.index("count_10m")] >= 3).any()  # bursts were exercised
    writer = make_writer(PROJECT)
    for card_id, state in states.items():
        assert writer.load(card(card_id)) == state
