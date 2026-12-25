"""Publishes every decision to Pub/Sub, the start of the audit trail."""

from __future__ import annotations

import asyncio
from typing import Any, Protocol

from google.api_core.exceptions import GoogleAPICallError, RetryError
from google.api_core.retry import Retry, if_transient_error
from google.cloud import pubsub_v1

from core.schemas import ScoredEvent


class PublishFailed(Exception):
    """The decision did not reach Pub/Sub."""


class EventPublisher(Protocol):
    async def publish(self, event: ScoredEvent) -> None: ...

    async def check(self) -> None: ...


class PubSubPublisher:
    def __init__(self, client: Any, topic_path: str, timeout_s: float) -> None:
        self._client = client
        self._topic = topic_path
        self._timeout_s = timeout_s
        self._retry = Retry(
            predicate=if_transient_error, initial=0.05, maximum=0.5, timeout=timeout_s
        )

    async def publish(self, event: ScoredEvent) -> None:
        try:
            future = self._client.publish(
                self._topic,
                event.model_dump_json().encode(),
                retry=self._retry,
                timeout=self._timeout_s,
                schema_version=str(event.schema_version),
            )
            await asyncio.wait_for(asyncio.wrap_future(future), self._timeout_s)
        except (GoogleAPICallError, RetryError, TimeoutError) as error:
            raise PublishFailed(f"{type(error).__name__}: {error}") from error

    async def check(self) -> None:
        def get_topic() -> None:
            self._client.get_topic(topic=self._topic, timeout=self._timeout_s, retry=None)

        try:
            await asyncio.wait_for(asyncio.to_thread(get_topic), self._timeout_s)
        except (GoogleAPICallError, RetryError, TimeoutError) as error:
            raise PublishFailed(f"{type(error).__name__}: {error}") from error


def make_pubsub_publisher(project: str, topic: str, timeout_s: float) -> PubSubPublisher:
    # A payment is waiting on each publish, so send at once instead of filling a batch.
    settings = pubsub_v1.types.BatchSettings(max_latency=0.001)
    client = pubsub_v1.PublisherClient(batch_settings=settings)
    return PubSubPublisher(client, client.topic_path(project, topic), timeout_s)
