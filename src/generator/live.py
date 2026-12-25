"""Live traffic: a repeatable schedule of payments, sent to the API in real time."""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import numpy as np

from core.schemas import MERCHANT_CATEGORIES, SCHEMA_VERSION
from generator.history import (
    CHANNELS,
    FRAUD_SCENARIOS,
    ONLINE,
    amounts_for,
    channels_for,
    make_uuids,
)
from generator.world import FOREIGN, World

MALFORMED = (
    b"not json at all",
    b"\xff\xfe\x00 broken bytes",
    b'{"transaction_id": "half a mess',
    b'{"transaction_id": "123", "amount": -5}',
    b"{}",
)


@dataclass(frozen=True)
class TrafficConfig:
    seed: int = 7
    seconds: int = 60
    rate: float = 10.0  # ordinary payments per second
    fraud_episodes: int = 2  # of each pattern
    repeats: int = 15  # the same request sent again
    late: int = 10
    malformed: int = 10  # broken messages put straight onto Pub/Sub


@dataclass(frozen=True)
class Planned:
    at: float  # seconds from the start
    scenario: str
    late_by_s: float
    body: dict[str, Any]
    repeat: bool = False


@dataclass(frozen=True)
class Sent:
    transaction_id: str
    scenario: str
    late: bool
    repeat: bool
    status: int
    decision: str | None
    latency_ms: float


def plan_traffic(world: World, cfg: TrafficConfig) -> list[Planned]:
    """The full schedule, in sending order. The same seed gives the same schedule."""
    rng = np.random.default_rng([cfg.seed, 3])
    n = int(cfg.seconds * cfg.rate)
    at = [rng.uniform(0, cfg.seconds, n)]
    card = [rng.choice(len(world.card_ids), n, p=world.activity)]
    favourite = world.favourites[card[0], rng.integers(0, world.favourites.shape[1], n)]
    merchant = [np.where(rng.random(n) < 0.7, favourite, rng.choice(world.domestic, n))]
    amount = [amounts_for(rng, world, card[0], merchant[0])]
    channel = [channels_for(rng, world, merchant[0])]
    scenario = ["normal"] * n

    sizes = {"card_testing": 12, "high_amount": 1, "unusual_country": 2, "merchant_burst": 12}
    for name in FRAUD_SCENARIOS:
        for _ in range(cfg.fraud_episodes):
            k = sizes[name]
            start = rng.uniform(0, cfg.seconds * 0.3)
            at.append(np.sort(rng.uniform(start, start + cfg.seconds * 0.6, k)))
            card.append(np.full(k, rng.integers(len(world.card_ids))))
            if name == "card_testing":
                merchant.append(np.full(k, rng.choice(world.online_friendly)))
                amount.append(rng.uniform(1, 150, k))
                channel.append(np.full(k, ONLINE))
            else:
                pool = world.domestic
                if name == "unusual_country":
                    pool = world.abroad[str(rng.choice(FOREIGN))]
                merchant.append(rng.choice(pool, k))
                size = {"high_amount": 15.0, "unusual_country": 3.0}.get(name, 1.5)
                amount.append(amounts_for(rng, world, card[-1], merchant[-1]) * size)
                channel.append(channels_for(rng, world, merchant[-1]))
            scenario += [name] * k

    times, cards, merchants = np.concatenate(at), np.concatenate(card), np.concatenate(merchant)
    rupees, channels = np.concatenate(amount), np.concatenate(channel)
    late = np.zeros(len(times))
    # Only ordinary payments are late, so the fraud patterns stay intact.
    late[rng.choice(n, min(cfg.late, n), replace=False)] = rng.uniform(660, 3600, min(cfg.late, n))
    planned = [
        Planned(
            at=float(times[i]),
            scenario=scenario[i],
            late_by_s=float(late[i]),
            body={
                "transaction_id": transaction_id,
                "card_id": str(world.card_ids[cards[i]]),
                "merchant_id": str(world.merchant_ids[merchants[i]]),
                "merchant_category": MERCHANT_CATEGORIES[world.merchant_category[merchants[i]]],
                "amount": f"{max(rupees[i], 1):.2f}",
                "currency": "INR",
                "country": str(world.merchant_country[merchants[i]]),
                "channel": str(CHANNELS[channels[i]]),
                "schema_version": SCHEMA_VERSION,
            },
        )
        for i, transaction_id in enumerate(make_uuids(rng, len(times)))
    ]
    for i in rng.choice(len(planned), min(cfg.repeats, len(planned)), replace=False):
        original = planned[i]
        planned.append(
            Planned(original.at + 2, original.scenario, original.late_by_s, original.body, True)
        )
    return sorted(planned, key=lambda p: p.at)


async def send_payment(client: httpx.AsyncClient, body: dict[str, Any], attempts: int = 5) -> Any:
    """Send with retries. The transaction ID stays the same, so a retry is always safe."""
    for attempt in range(1, attempts + 1):
        try:
            response = await client.post("/v1/score", json=body)
            if response.status_code < 500:
                return response
        except httpx.TransportError:
            if attempt == attempts:
                raise
        await asyncio.sleep(0.2 * 2**attempt)
    return response


async def send_traffic(
    client: httpx.AsyncClient,
    planned: Iterable[Planned],
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> list[Sent]:
    """Send each payment at its time, without waiting for earlier ones to finish."""
    started = time.monotonic()
    bodies: dict[str, dict[str, Any]] = {}

    async def send(p: Planned) -> Sent:
        await sleep(max(0.0, p.at - (time.monotonic() - started)))
        key = p.body["transaction_id"]
        # A repeat must be the same request, including its original event time.
        event_time = datetime.now(UTC) - timedelta(seconds=p.late_by_s)
        body = bodies.setdefault(key, p.body | {"event_time": event_time.isoformat()})
        sent_at = time.perf_counter()
        response = await send_payment(client, body)
        latency = (time.perf_counter() - sent_at) * 1000
        decision = response.json()["decision"] if response.status_code == 200 else None
        return Sent(
            key, p.scenario, p.late_by_s > 0, p.repeat, response.status_code, decision, latency
        )

    return list(await asyncio.gather(*(send(p) for p in planned)))


def write_sent(sent: list[Sent], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("".join(json.dumps(asdict(s)) + "\n" for s in sent))
