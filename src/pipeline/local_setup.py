"""Prepares the local emulators: topics, subscriptions, and the card state from history."""

from __future__ import annotations

import argparse
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
from google.api_core.exceptions import AlreadyExists, DeadlineExceeded, ServiceUnavailable
from google.cloud import pubsub_v1

from core.features import CardState
from core.names import (
    SUBSCRIPTION_DEAD_LETTER,
    SUBSCRIPTION_PIPELINE,
    TOPIC_DEAD_LETTER,
    TOPIC_SCORED,
)
from pipeline.state_store import make_writer

RESOURCES = {
    TOPIC_SCORED: SUBSCRIPTION_PIPELINE,
    TOPIC_DEAD_LETTER: SUBSCRIPTION_DEAD_LETTER,
}


def when_ready(call: Callable[[], Any], timeout_s: float = 90) -> None:
    """Run once the emulator accepts connections. "Already exists" counts as success."""
    deadline = time.monotonic() + timeout_s
    while True:
        try:
            call()
            return
        except AlreadyExists:
            return
        except (ServiceUnavailable, DeadlineExceeded):
            if time.monotonic() > deadline:
                raise
            time.sleep(1)


def create_pubsub(project: str) -> None:
    publisher, subscriber = pubsub_v1.PublisherClient(), pubsub_v1.SubscriberClient()
    for topic_id, subscription_id in RESOURCES.items():
        topic = publisher.topic_path(project, topic_id)
        subscription = subscriber.subscription_path(project, subscription_id)

        def create_topic(name: str = topic) -> None:
            publisher.create_topic(name=name, retry=None, timeout=5)

        def create_subscription(name: str = subscription, topic: str = topic) -> None:
            subscriber.create_subscription(
                request={"name": name, "topic": topic, "ack_deadline_seconds": 60},
                retry=None,
                timeout=5,
            )

        when_ready(create_topic)
        when_ready(create_subscription)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True)
    parser.add_argument("--states", type=Path, default=Path("data/features/card_states.parquet"))
    args = parser.parse_args()
    create_pubsub(args.project)
    table = pq.read_table(args.states).to_pydict()
    states = {
        card: CardState.from_bytes(raw)
        for card, raw in zip(table["card_id"], table["state"], strict=True)
    }
    writer = make_writer(args.project)
    when_ready(lambda: writer.load("readiness"))
    writer.seed(states)
    print(f"topics ready, state loaded for {len(states):,} cards", flush=True)


if __name__ == "__main__":
    main()
