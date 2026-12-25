"""The pipeline's logic on Beam's test runner, with card state held in memory."""

import base64
import json
import random
import time
from collections import Counter
from datetime import timedelta

import apache_beam as beam
import pytest
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.test_stream import TestStream
from apache_beam.testing.util import assert_that, equal_to

from conftest import T0, payment_dict
from core.features import CardState, FeatureInput
from core.schemas import Payment
from pipeline import transforms
from pipeline.transforms import ProcessEvents, UpdateCardState, WriteJsonLines

STATES: dict[str, CardState] = {}


class MemoryWriter:
    def apply(self, card_id, x):
        if card_id == "card_corrupt":
            raise ValueError("bad document")
        return STATES.setdefault(card_id, CardState()).apply(x)


@pytest.fixture(autouse=True)
def empty_states():
    STATES.clear()


def message(n=1, scored_after=timedelta(seconds=1), **changes) -> bytes:
    payment = Payment.model_validate(payment_dict(n, **changes))
    extra = {
        "fraud_score": 0.1,
        "decision": "approve",
        "model_version": "m1",
        "scored_at": (payment.event_time + scored_after).isoformat(),
    }
    return json.dumps(payment.model_dump(mode="json") | extra).encode()


def run(messages, check_rows=None, check_dead=None):
    """Streams the messages in small bundles, as Pub/Sub would."""
    options = PipelineOptions()
    options.view_as(StandardOptions).streaming = True
    stream = TestStream()
    for i in range(0, len(messages), 5):
        stream = stream.add_elements(messages[i : i + 5]).advance_processing_time(1)
    stream = stream.advance_watermark_to_infinity()
    with TestPipeline(options=options) as p:
        rows, dead = p | stream | ProcessEvents(MemoryWriter)
        if check_rows:
            assert_that(rows, check_rows, label="rows")
        if check_dead:
            assert_that(dead, check_dead, label="dead")


def summary(expected):
    """Checks (transaction number, is_late, state_result) for every row."""

    def check(rows):
        got = sorted(
            (int(r["transaction_id"][-4:], 16), r["is_late"], r["state_result"]) for r in rows
        )
        assert got == sorted(expected), got

    return check


def test_duplicates_are_stored_and_counted_once():
    run(
        [message(1), message(1), message(2), message(1), message(3), message(2), message(1)],
        check_rows=summary([(n, False, "applied") for n in (1, 2, 3)]),
        check_dead=equal_to([]),
    )
    assert STATES["card_000001"].total_count == 3


def test_late_events_are_stored_and_flagged_but_do_not_change_state():
    limit = timedelta(minutes=10)
    run(
        [
            message(1),
            message(2, scored_after=limit),
            message(3, scored_after=limit + timedelta(milliseconds=1)),
            message(4, scored_after=timedelta(days=2)),
        ],
        check_rows=summary(
            [(1, False, "applied"), (2, False, "applied"), (3, True, "late"), (4, True, "late")]
        ),
    )
    assert STATES["card_000001"].total_count == 2


def test_malformed_events_go_to_the_dead_letter_output():
    good = json.loads(message(1))
    bad = [
        b"\xff\xfe not text",
        b"{}",
        b'{"truncated": ',
        json.dumps(good | {"amount": "-1"}).encode(),
        json.dumps(good | {"is_fraud": True}).encode(),
        json.dumps({k: v for k, v in good.items() if k != "decision"}).encode(),
    ]

    def check(dead):
        records = [json.loads(d) for d in dead]
        assert Counter(base64.b64decode(r["payload_base64"]) for r in records) == Counter(bad)
        assert all(r["reasons"] for r in records)
        assert any(r["reasons"][0]["field"] == "decision" for r in records)

    run([*bad, message(1)], check_rows=summary([(1, False, "applied")]), check_dead=check)


def test_corrupt_card_state_does_not_stop_the_pipeline():
    run(
        [message(1, card_id="card_corrupt"), message(2)],
        check_rows=summary([(1, False, "unreadable_state"), (2, False, "applied")]),
    )


def test_an_unavailable_store_fails_the_bundle_so_it_is_retried():
    class Down:
        def apply(self, card_id, x):
            raise ConnectionError("firestore down")

    step = UpdateCardState(Down)
    step.setup()
    with pytest.raises(ConnectionError):
        list(step.process(message(1).decode()))


def test_retry_after_a_crash_still_stores_the_row():
    """The worker updated state, then died before storing the row."""
    step = UpdateCardState(MemoryWriter)
    step.setup()
    list(step.process(message(1).decode()))
    (row,) = step.process(message(1).decode())
    assert row["state_result"] == "duplicate"
    assert row["transaction_id"] == json.loads(message(1))["transaction_id"]
    assert STATES["card_000001"].total_count == 1


def test_disorder_and_duplicates_leave_the_same_state_as_a_clean_run():
    events = [
        message(
            n,
            card_id=f"card_{n % 3}",
            amount=f"{n}.50",
            merchant_id=f"m_{n % 7}",
            event_time=(T0 + timedelta(seconds=37 * n)).isoformat(),
        )
        for n in range(1, 60)
    ]
    expected: dict[str, CardState] = {}
    for e in events:
        fields = json.loads(e)
        payment = Payment.model_validate({k: fields[k] for k in Payment.model_fields})
        state = expected.setdefault(payment.card_id, CardState())
        state.apply(FeatureInput.from_payment(payment))

    messy = events + events[::4]
    random.Random(1).shuffle(messy)
    run(messy)
    assert {k: s.to_bytes() for k, s in STATES.items()} == {
        k: s.to_bytes() for k, s in expected.items()
    }


def test_dedupe_forgets_ids_after_a_day():
    options = PipelineOptions()
    options.view_as(StandardOptions).streaming = True
    # The test clock starts at zero but the timer is set from the real one.
    a_day_from_now = int(time.time()) + transforms.DEDUPE_SECONDS + 60
    stream = (
        TestStream()
        .add_elements([message(1), message(1)])
        .advance_processing_time(a_day_from_now)
        .add_elements([message(1)])
        .advance_watermark_to_infinity()
    )
    # The third copy gets past deduplication, but card state still recognises it.
    with TestPipeline(options=options) as p:
        rows, _ = p | stream | ProcessEvents(MemoryWriter)
        assert_that(rows, summary([(1, False, "applied"), (1, False, "duplicate")]))
    assert STATES["card_000001"].total_count == 1


def test_local_warehouse_files(tmp_path):
    with TestPipeline() as p:
        rows = p | beam.Create([{"a": 1}, {"a": 2}, {"a": 3}])
        rows | beam.ParDo(WriteJsonLines(str(tmp_path / "w")))
    lines = [x for f in (tmp_path / "w").iterdir() for x in f.read_text().splitlines()]
    assert sorted(json.loads(line)["a"] for line in lines) == [1, 2, 3]
