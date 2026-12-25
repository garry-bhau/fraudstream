"""The pipeline's steps, separate from where events come from and where they go."""

from __future__ import annotations

import base64
import json
import logging
import uuid
from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import apache_beam as beam
from apache_beam.coders import BooleanCoder
from apache_beam.metrics import Metrics
from apache_beam.transforms.timeutil import TimeDomain
from apache_beam.transforms.userstate import (
    ReadModifyWriteStateSpec,
    TimerSpec,
    on_timer,
)
from apache_beam.utils.timestamp import Duration, Timestamp
from pydantic import ValidationError

from core.features import ALLOWED_LATENESS_MS, ApplyResult, FeatureInput
from core.schemas import ScoredEvent, to_ms

log = logging.getLogger("fraudstream.pipeline")

NAMESPACE = "fraudstream"
DEAD = "dead"
DEDUPE_SECONDS = 24 * 3600


class ParseEvent(beam.DoFn):
    """Validates a message. Bad messages go to the dead-letter output with the reason."""

    def process(self, message: bytes) -> Iterator[Any]:
        try:
            event = ScoredEvent.model_validate_json(message)
        except ValidationError as error:
            Metrics.counter(NAMESPACE, "dead_letter").inc()
            reasons = [
                {"field": ".".join(map(str, e["loc"])), "problem": e["msg"]}
                for e in error.errors(include_url=False, include_input=False)
            ]
            record = {
                "reasons": reasons,
                "received_at": datetime.now(UTC).isoformat(),
                # base64, because a broken message may not be text at all.
                "payload_base64": base64.b64encode(message).decode(),
            }
            yield beam.pvalue.TaggedOutput(DEAD, json.dumps(record).encode())
        else:
            yield str(event.transaction_id), event.model_dump_json()


class Deduplicate(beam.DoFn):
    """Keeps the first event for each transaction ID and forgets the ID after a day."""

    SEEN = ReadModifyWriteStateSpec("seen", BooleanCoder())
    EXPIRY = TimerSpec("expiry", TimeDomain.REAL_TIME)

    def process(
        self,
        element: tuple[str, str],
        seen: Any = beam.DoFn.StateParam(SEEN),
        expiry: Any = beam.DoFn.TimerParam(EXPIRY),
    ) -> Iterator[str]:
        if seen.read():
            Metrics.counter(NAMESPACE, "duplicate").inc()
            return
        seen.write(True)
        expiry.set(Timestamp.now() + Duration(seconds=DEDUPE_SECONDS))
        yield element[1]

    @on_timer(EXPIRY)
    def forget(self, seen: Any = beam.DoFn.StateParam(SEEN)) -> None:
        seen.clear()


class UpdateCardState(beam.DoFn):
    """Adds the payment to its card's state and describes what happened in the output row."""

    def __init__(self, make_writer: Callable[[], Any]) -> None:
        self._make_writer = make_writer
        self._writer: Any = None

    def setup(self) -> None:
        self._writer = self._make_writer()

    def process(self, element: str) -> Iterator[dict[str, Any]]:
        event = ScoredEvent.model_validate_json(element)
        result = self._apply(event)
        Metrics.counter(NAMESPACE, f"state_{result.value}").inc()
        # The row is stored whatever the result. If a worker died after updating state but
        # before storing, the retry sees "duplicate" here and the row must still be written.
        yield {
            **event.model_dump(mode="json"),
            "is_late": result is ApplyResult.LATE,
            "state_result": result.value,
            "processed_at": datetime.now(UTC).isoformat(),
        }

    def _apply(self, event: ScoredEvent) -> ApplyResult:
        # Measured to when the API saw the payment, so a pipeline backlog never makes
        # punctual payments count as late.
        if to_ms(event.scored_at) - event.event_ms > ALLOWED_LATENESS_MS:
            return ApplyResult.LATE
        try:
            result: ApplyResult = self._writer.apply(
                event.card_id, FeatureInput.from_payment(event)
            )
        except (ValueError, KeyError, TypeError):
            # Retrying can't repair a corrupt document. Keep the audit row and move on; the
            # API sends this card's payments to review until the document is replaced.
            log.exception("unreadable state for card %s", event.card_id)
            return ApplyResult.UNREADABLE
        return result


class WriteJsonLines(beam.DoFn):
    """Local stand-in for BigQuery: appends rows to JSON-lines files."""

    def __init__(self, folder: str) -> None:
        self._folder = folder

    def setup(self) -> None:
        Path(self._folder).mkdir(parents=True, exist_ok=True)
        self._path = Path(self._folder) / f"transactions-{uuid.uuid4().hex}.jsonl"

    def start_bundle(self) -> None:
        self._rows: list[str] = []

    def process(self, row: dict[str, Any]) -> Iterator[Any]:
        self._rows.append(json.dumps(row))
        yield from ()  # Beam requires an iterable, even from a sink

    def finish_bundle(self) -> None:
        if self._rows:
            with self._path.open("a") as f:
                f.write("\n".join(self._rows) + "\n")


class ProcessEvents(beam.PTransform):
    """Raw messages in; clean rows and dead letters out."""

    def __init__(self, make_writer: Callable[[], Any]) -> None:
        super().__init__()
        self._make_writer = make_writer

    def expand(self, messages: Any) -> Any:
        parsed = messages | "Validate" >> beam.ParDo(ParseEvent()).with_outputs(DEAD, main="ok")
        rows = (
            parsed.ok
            # Beam needs to know this is a keyed collection before it allows per-key state.
            | "Key" >> beam.Map(lambda pair: pair).with_output_types(tuple[str, str])
            | "Deduplicate" >> beam.ParDo(Deduplicate()).with_output_types(str)
            | "UpdateCardState" >> beam.ParDo(UpdateCardState(self._make_writer))
        )
        return rows, parsed[DEAD]
