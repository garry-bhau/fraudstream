"""HTTP layer. Run with: uvicorn --factory api.app:create_app"""

from __future__ import annotations

import asyncio
import json
import logging
import sys
import time
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from uuid import UUID

from fastapi import FastAPI, HTTPException, Request, Response
from pydantic import AwareDatetime, BaseModel

from api.config import Settings
from api.publisher import PublishFailed, make_pubsub_publisher
from api.service import EventInFuture, ScoringService, TransactionConflict
from api.store import StoreUnavailable, make_firestore_store
from core.model import FraudModel
from core.schemas import Decision, Payment

log = logging.getLogger("fraudstream.api")


class ScoreResponse(BaseModel):
    transaction_id: UUID
    fraud_score: float | None
    decision: Decision
    reasons: list[str]
    model_version: str
    scored_at: AwareDatetime


class JsonFormatter(logging.Formatter):
    """One JSON object per line, which Cloud Logging parses into fields."""

    def format(self, record: logging.LogRecord) -> str:
        entry = {"severity": record.levelname, "message": record.getMessage()}
        if record.exc_info:
            entry["message"] += "\n" + self.formatException(record.exc_info)
        return json.dumps(entry | getattr(record, "fields", {}))


def configure_logging() -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    logger = logging.getLogger("fraudstream")
    logger.handlers = [handler]
    logger.setLevel(logging.INFO)
    logger.propagate = False


def service_from_env() -> ScoringService:
    s = Settings.from_env()
    return ScoringService(
        model=FraudModel.load(s.model_dir),
        store=make_firestore_store(s.project, s.store_timeout_s, s.store_attempts),
        publisher=make_pubsub_publisher(s.project, s.topic, s.publish_timeout_s),
    )


def create_app(make_service: Callable[[], ScoringService] = service_from_env) -> FastAPI:
    configure_logging()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        # A missing or mismatched model stops the service from starting at all.
        app.state.service = make_service()
        yield

    app = FastAPI(title="FraudStream scoring API", version="1", lifespan=lifespan)

    @app.post("/v1/score")
    async def score(payment: Payment, request: Request) -> ScoreResponse:
        started = time.perf_counter()
        service: ScoringService = request.app.state.service
        try:
            saved = await service.score(payment)
        except EventInFuture:
            raise HTTPException(422, "event_time is in the future") from None
        except TransactionConflict:
            raise HTTPException(
                409, "transaction_id was already used for a different payment"
            ) from None
        except PublishFailed as error:
            log.error("decision not published: %s", error)
            raise HTTPException(
                503,
                "decision could not be recorded; retry with the same transaction_id",
                headers={"Retry-After": "1"},
            ) from None
        event = saved.event
        log.info(
            "scored",
            extra={
                "fields": {
                    "transaction_id": str(event.transaction_id),
                    "decision": event.decision.value,
                    "model_version": event.model_version,
                    "latency_ms": round((time.perf_counter() - started) * 1000, 1),
                }
            },
        )
        return ScoreResponse(
            transaction_id=event.transaction_id,
            fraud_score=event.fraud_score,
            decision=event.decision,
            reasons=saved.reasons,
            model_version=event.model_version,
            scored_at=event.scored_at,
        )

    @app.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/ready")
    async def ready(request: Request, response: Response) -> dict[str, str]:
        service: ScoringService = request.app.state.service
        results = await asyncio.gather(
            service.store.check(), service.publisher.check(), return_exceptions=True
        )
        checks = {}
        for name, result in zip(("firestore", "pubsub"), results, strict=True):
            if result is not None and not isinstance(result, StoreUnavailable | PublishFailed):
                raise result
            checks[name] = "ok" if result is None else "unavailable"
        if set(checks.values()) != {"ok"}:
            response.status_code = 503
        return {"model": service.model.version, **checks}

    return app
