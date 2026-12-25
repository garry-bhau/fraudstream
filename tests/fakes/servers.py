"""Small in-memory Firestore and Pub/Sub servers that speak the real gRPC protocol.

They let the real Google client libraries run in tests without Docker. They implement only
the calls FraudStream makes and reject everything else. Docker Compose and CI use Google's
own emulators; the integration tests run against either.
"""

from __future__ import annotations

import argparse
import itertools
import threading
import time
from collections import defaultdict, deque
from concurrent import futures
from datetime import UTC, datetime, timedelta
from typing import Any

import grpc
from google.cloud.firestore_v1 import types as fs
from google.protobuf import empty_pb2
from google.pubsub_v1 import types as ps


def _unary(method, request_type, response_type):
    def serialize(message):
        if isinstance(message, empty_pb2.Empty):
            return message.SerializeToString()
        return response_type.serialize(message)

    return grpc.unary_unary_rpc_method_handler(
        method, request_deserializer=request_type.deserialize, response_serializer=serialize
    )


def _serve(port: int, services: dict[str, dict[str, Any]]) -> tuple[grpc.Server, int]:
    server = grpc.server(futures.ThreadPoolExecutor(32))
    for name, methods in services.items():
        server.add_generic_rpc_handlers((grpc.method_handlers_generic_handler(name, methods),))
    bound = server.add_insecure_port(f"0.0.0.0:{port}")
    server.start()
    return server, bound


class FakeFirestore:
    """Documents with create preconditions and optimistic transactions."""

    def __init__(self, port: int = 0) -> None:
        self._lock = threading.Lock()
        self._docs: dict[str, tuple[Any, datetime, datetime]] = {}
        self._reads: dict[bytes, dict[str, datetime | None]] = {}
        self._ids = itertools.count(1)
        self._now = datetime.now(UTC)
        self.server, self.port = _serve(
            port,
            {
                "google.firestore.v1.Firestore": {
                    "BatchGetDocuments": grpc.unary_stream_rpc_method_handler(
                        self._batch_get,
                        request_deserializer=fs.BatchGetDocumentsRequest.deserialize,
                        response_serializer=fs.BatchGetDocumentsResponse.serialize,
                    ),
                    "BeginTransaction": _unary(
                        self._begin, fs.BeginTransactionRequest, fs.BeginTransactionResponse
                    ),
                    "Commit": _unary(self._commit, fs.CommitRequest, fs.CommitResponse),
                    "Rollback": _unary(self._rollback, fs.RollbackRequest, None),
                }
            },
        )

    def _tick(self) -> datetime:
        self._now = max(datetime.now(UTC), self._now + timedelta(microseconds=1))
        return self._now

    def _batch_get(self, request, context):
        with self._lock:
            now = self._tick()
            responses = []
            for name in request.documents:
                doc = self._docs.get(name)
                if request.transaction:
                    self._reads[request.transaction][name] = doc and doc[2]
                if doc is None:
                    responses.append(fs.BatchGetDocumentsResponse(missing=name, read_time=now))
                else:
                    found = fs.Document(
                        name=name, fields=doc[0], create_time=doc[1], update_time=doc[2]
                    )
                    responses.append(fs.BatchGetDocumentsResponse(found=found, read_time=now))
        yield from responses

    def _begin(self, request, context):
        with self._lock:
            transaction = f"txn-{next(self._ids)}".encode()
            self._reads[transaction] = {}
            return fs.BeginTransactionResponse(transaction=transaction)

    def _rollback(self, request, context):
        with self._lock:
            self._reads.pop(request.transaction, None)
            return empty_pb2.Empty()

    def _commit(self, request, context):
        with self._lock:
            for name, seen in self._reads.pop(request.transaction, {}).items():
                current = self._docs.get(name)
                if (current and current[2]) != seen:
                    context.abort(grpc.StatusCode.ABORTED, "document changed; retry")
            for write in request.writes:
                if "update" not in write or write.update_mask.field_paths:
                    context.abort(grpc.StatusCode.UNIMPLEMENTED, "only whole-document writes")
                exists = write.update.name in self._docs
                if "exists" in write.current_document and write.current_document.exists != exists:
                    code = "ALREADY_EXISTS" if exists else "NOT_FOUND"
                    context.abort(getattr(grpc.StatusCode, code), write.update.name)
            now = self._tick()
            for write in request.writes:
                created = self._docs.get(write.update.name, (None, now))[1]
                self._docs[write.update.name] = (dict(write.update.fields), created, now)
            results = [fs.WriteResult(update_time=now) for _ in request.writes]
            return fs.CommitResponse(write_results=results, commit_time=now)


class FakePubSub:
    """Topics and pull subscriptions with acknowledgement deadlines and redelivery."""

    PULL_WAIT_S = 0.5

    def __init__(self, port: int = 0) -> None:
        self._changed = threading.Condition()
        self._topics: dict[str, list[str]] = {}
        self._ready: dict[str, deque] = {}
        self._leased: dict[str, dict[str, tuple[Any, float]]] = defaultdict(dict)
        self._deadline: dict[str, int] = {}
        self._ids = itertools.count(1)
        self.server, self.port = _serve(
            port,
            {
                "google.pubsub.v1.Publisher": {
                    "CreateTopic": _unary(self._create_topic, ps.Topic, ps.Topic),
                    "GetTopic": _unary(self._get_topic, ps.GetTopicRequest, ps.Topic),
                    "Publish": _unary(self._publish, ps.PublishRequest, ps.PublishResponse),
                },
                "google.pubsub.v1.Subscriber": {
                    "CreateSubscription": _unary(self._subscribe, ps.Subscription, ps.Subscription),
                    "Pull": _unary(self._pull, ps.PullRequest, ps.PullResponse),
                    "Acknowledge": _unary(self._acknowledge, ps.AcknowledgeRequest, None),
                },
            },
        )

    def _create_topic(self, request, context):
        with self._changed:
            if request.name in self._topics:
                context.abort(grpc.StatusCode.ALREADY_EXISTS, request.name)
            self._topics[request.name] = []
            return request

    def _get_topic(self, request, context):
        with self._changed:
            if request.topic not in self._topics:
                context.abort(grpc.StatusCode.NOT_FOUND, request.topic)
            return ps.Topic(name=request.topic)

    def _subscribe(self, request, context):
        with self._changed:
            if request.topic not in self._topics:
                context.abort(grpc.StatusCode.NOT_FOUND, request.topic)
            if request.name in self._ready:
                context.abort(grpc.StatusCode.ALREADY_EXISTS, request.name)
            self._topics[request.topic].append(request.name)
            self._ready[request.name] = deque()
            self._deadline[request.name] = request.ack_deadline_seconds or 10
            return request

    def _publish(self, request, context):
        with self._changed:
            if request.topic not in self._topics:
                context.abort(grpc.StatusCode.NOT_FOUND, request.topic)
            ids = []
            for message in request.messages:
                message.message_id = str(next(self._ids))
                message.publish_time = datetime.now(UTC)
                ids.append(message.message_id)
                for subscription in self._topics[request.topic]:
                    self._ready[subscription].append(message)
            self._changed.notify_all()
            return ps.PublishResponse(message_ids=ids)

    def _pull(self, request, context):
        name = request.subscription
        with self._changed:
            if name not in self._ready:
                context.abort(grpc.StatusCode.NOT_FOUND, name)
            leased, ready = self._leased[name], self._ready[name]
            for ack_id in [a for a, (_, until) in leased.items() if until < time.monotonic()]:
                ready.append(leased.pop(ack_id)[0])
            self._changed.wait_for(lambda: ready, timeout=self.PULL_WAIT_S)
            received = []
            while ready and len(received) < request.max_messages:
                message, ack_id = ready.popleft(), f"ack-{next(self._ids)}"
                leased[ack_id] = (message, time.monotonic() + self._deadline[name])
                received.append(ps.ReceivedMessage(ack_id=ack_id, message=message))
            return ps.PullResponse(received_messages=received)

    def _acknowledge(self, request, context):
        with self._changed:
            for ack_id in request.ack_ids:
                self._leased[request.subscription].pop(ack_id, None)
            return empty_pb2.Empty()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--firestore-port", type=int, default=8080)
    parser.add_argument("--pubsub-port", type=int, default=8085)
    args = parser.parse_args()
    firestore, pubsub = FakeFirestore(args.firestore_port), FakePubSub(args.pubsub_port)
    print(f"fake Firestore on {firestore.port}, fake Pub/Sub on {pubsub.port}", flush=True)
    firestore.server.wait_for_termination()


if __name__ == "__main__":
    main()
