"""Points the Google clients at an emulator: a real one if configured, otherwise the fakes."""

import os
import uuid

import pytest

from fakes.servers import FakeFirestore, FakePubSub

PROJECT = "fraudstream-test"


@pytest.fixture(scope="session", autouse=True)
def emulators():
    servers = []
    for variable, fake in (
        ("FIRESTORE_EMULATOR_HOST", FakeFirestore),
        ("PUBSUB_EMULATOR_HOST", FakePubSub),
    ):
        if variable not in os.environ:
            server = fake()
            servers.append(server)
            os.environ[variable] = f"localhost:{server.port}"
    yield
    for server in servers:
        server.server.stop(None)


@pytest.fixture
def busy_firestore(monkeypatch):
    """A private stand-in. Set `busy` to refuse writes, which a real emulator can't do on demand."""
    fake = FakeFirestore()
    monkeypatch.setenv("FIRESTORE_EMULATOR_HOST", f"localhost:{fake.port}")
    yield fake
    fake.server.stop(None)


@pytest.fixture
def unique():
    """A suffix that keeps tests apart on a shared emulator."""
    return uuid.uuid4().hex[:12]


@pytest.fixture
def pubsub_pair(unique):
    """A new topic and subscription. Returns (topic name, publisher, pull function)."""
    from google.cloud import pubsub_v1

    publisher, subscriber = pubsub_v1.PublisherClient(), pubsub_v1.SubscriberClient()
    topic = publisher.topic_path(PROJECT, f"t-{unique}")
    subscription = subscriber.subscription_path(PROJECT, f"s-{unique}")
    publisher.create_topic(name=topic)
    subscriber.create_subscription(name=subscription, topic=topic)

    def pull(expected: int) -> list[bytes]:
        received: list[bytes] = []
        for _ in range(20):
            response = subscriber.pull(subscription=subscription, max_messages=100, timeout=30)
            ids = [m.ack_id for m in response.received_messages]
            if ids:
                subscriber.acknowledge(subscription=subscription, ack_ids=ids)
            received += [m.message.data for m in response.received_messages]
            if len(received) >= expected:
                break
        return received

    return f"t-{unique}", publisher, pull
