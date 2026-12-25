import pytest
from google.api_core.exceptions import ServiceUnavailable

from core.names import TOPIC_SCORED
from generator.demo import count_dead_letters, publish_malformed
from generator.live import MALFORMED
from pipeline.local_setup import create_pubsub, when_ready

pytestmark = pytest.mark.integration


def test_setup_can_run_twice_and_messages_flow(unique):
    from google.cloud import pubsub_v1

    project = f"setup-{unique}"
    create_pubsub(project)
    create_pubsub(project)
    publish_malformed(project, len(MALFORMED))
    subscriber = pubsub_v1.SubscriberClient()
    received = subscriber.pull(
        subscription=f"projects/{project}/subscriptions/{TOPIC_SCORED}-pipeline",
        max_messages=10,
        timeout=30,
    )
    assert {m.message.data for m in received.received_messages} <= set(MALFORMED)
    assert received.received_messages
    assert count_dead_letters(project, expected=1, timeout_s=1) == 0


def test_setup_waits_for_the_emulator_but_not_for_ever():
    calls = []

    def starting_up():
        calls.append(1)
        if len(calls) < 2:
            raise ServiceUnavailable("starting")

    when_ready(starting_up)
    assert len(calls) == 2

    def down():
        raise ServiceUnavailable("down")

    with pytest.raises(ServiceUnavailable):
        when_ready(down, timeout_s=0)
