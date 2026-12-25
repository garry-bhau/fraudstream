"""Runs the streaming pipeline.

Locally: python -m pipeline.main --project fraudstream-local --out run/warehouse
"""

from __future__ import annotations

import argparse
import functools
import logging

import apache_beam as beam
from apache_beam.io.gcp.pubsub import ReadFromPubSub, WriteToPubSub
from apache_beam.options.pipeline_options import PipelineOptions

from core.names import SUBSCRIPTION_PIPELINE, TOPIC_DEAD_LETTER
from pipeline.state_store import make_writer
from pipeline.transforms import ProcessEvents, WriteJsonLines


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True)
    parser.add_argument("--subscription", default=SUBSCRIPTION_PIPELINE)
    parser.add_argument("--dead-letter-topic", default=TOPIC_DEAD_LETTER)
    parser.add_argument("--out", required=True, help="folder for the local warehouse files")
    args, beam_args = parser.parse_known_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s %(message)s")

    options = PipelineOptions(beam_args, streaming=True, project=args.project)
    with beam.Pipeline(options=options) as p:
        messages = p | "Read" >> ReadFromPubSub(
            subscription=f"projects/{args.project}/subscriptions/{args.subscription}"
        )
        rows, dead = messages | ProcessEvents(functools.partial(make_writer, args.project))
        rows | "Store" >> beam.ParDo(WriteJsonLines(args.out))
        dead | "DeadLetter" >> WriteToPubSub(
            f"projects/{args.project}/topics/{args.dead_letter_topic}"
        )


if __name__ == "__main__":
    main()
