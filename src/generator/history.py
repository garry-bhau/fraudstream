"""Ninety days of payment history with planted fraud and innocent look-alikes.

Writes three separate files:
  transactions.parquet  payments only, exactly the payment event fields
  labels.parquet        transaction_id, is_fraud, label_time (arrives days later)
  scenarios.parquet     which pattern produced each payment; for the evaluation report only
"""

from __future__ import annotations

import argparse
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import numpy as np
import numpy.typing as npt
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from core.schemas import MERCHANT_CATEGORIES, SCHEMA_VERSION, to_ms
from generator.world import (
    CASH,
    FOREIGN,
    ONLINE_SHARE,
    SPEND_FACTOR,
    FloatArray,
    IntArray,
    World,
    build_world,
)

DAY_MS = 86_400_000
MINUTE_MS = 60_000
IST_OFFSET_MS = 330 * MINUTE_MS
CHANNELS = np.array(["online", "in_store", "atm"])
ONLINE, IN_STORE, ATM = 0, 1, 2

FRAUD_SCENARIOS = ("card_testing", "high_amount", "unusual_country", "merchant_burst")
FRAUD_SHARE = {  # share of fraudulent payments
    "card_testing": 0.30,
    "high_amount": 0.20,
    "unusual_country": 0.20,
    "merchant_burst": 0.30,
}
# Local-time weight of each hour: quiet nights, a lunch bump, a busy evening.
_HOURS = np.array([1, 1, 1, 1, 1, 2, 4, 6, 8, 9, 10, 11, 12, 11, 9, 9, 10, 12, 14, 15, 13, 9, 5, 2])


@dataclass(frozen=True)
class HistoryConfig:
    seed: int = 42
    n_cards: int = 10_000
    n_payments: int = 2_000_000
    days: int = 90
    fraud_rate: float = 0.005
    start: datetime = datetime(2026, 7, 1, tzinfo=UTC)


@dataclass
class Batch:
    """Columns for a group of payments. Scenario is kept beside them, never inside."""

    card: IntArray
    merchant: IntArray
    ms: IntArray
    amount: FloatArray
    channel: IntArray
    scenario: npt.NDArray[np.str_]


def channels_for(rng: np.random.Generator, world: World, merchant: IntArray) -> IntArray:
    category = world.merchant_category[merchant]
    online = rng.random(len(merchant)) < ONLINE_SHARE[category]
    return np.where(category == CASH, ATM, np.where(online, ONLINE, IN_STORE)).astype(np.int64)


def amounts_for(
    rng: np.random.Generator, world: World, card: IntArray, merchant: IntArray
) -> FloatArray:
    noise = np.exp(rng.normal(0, 1, len(card)) * world.spend_spread[card])
    factor = SPEND_FACTOR[world.merchant_category[merchant]]
    amounts: FloatArray = world.typical_spend[card] * factor * noise
    return amounts


def _times(rng: np.random.Generator, cfg: HistoryConfig, n: int) -> IntArray:
    day = rng.integers(0, cfg.days, n)
    hour = rng.choice(24, n, p=_HOURS / _HOURS.sum())
    local = day * DAY_MS + hour * 60 * MINUTE_MS + rng.integers(0, 60 * MINUTE_MS, n)
    # Wrap within the period so shifting to UTC never leaves it.
    times: IntArray = to_ms(cfg.start) + (local - IST_OFFSET_MS) % (cfg.days * DAY_MS)
    return times


def _episodes(
    rng: np.random.Generator, cfg: HistoryConfig, sizes: IntArray, span_minutes: tuple[float, float]
) -> tuple[IntArray, IntArray]:
    """Spread each episode's payments over a random span. Returns (episode index, time)."""
    episode = np.repeat(np.arange(len(sizes)), sizes)
    span = rng.uniform(*span_minutes, len(sizes)) * MINUTE_MS
    offset = (rng.random(len(episode)) * span[episode]).astype(np.int64)
    end = to_ms(cfg.start) + cfg.days * DAY_MS - 1
    return episode, np.minimum(_times(rng, cfg, len(sizes))[episode] + offset, end)


def _label(name: str, n: int) -> npt.NDArray[np.str_]:
    return np.full(n, name, dtype="U20")


def _legitimate(rng: np.random.Generator, world: World, cfg: HistoryConfig, n: int) -> list[Batch]:
    """Ordinary spending, including behaviour that looks like fraud but is not."""
    n_cards = cfg.n_cards
    batches = []

    # Shopping trips: several shops in an hour or two.
    sizes = rng.integers(4, 10, max(1, int(n * 0.0015)))
    episode, ms = _episodes(rng, cfg, sizes, (30, 120))
    card = rng.choice(n_cards, len(sizes), p=world.activity)[episode]
    merchant = rng.choice(world.domestic, len(card))
    batches.append(
        Batch(card, merchant, ms, amounts_for(rng, world, card, merchant),
              channels_for(rng, world, merchant), _label("shopping_trip", len(card)))
    )  # fmt: skip

    # Runs of small online top-ups, such as games or transit.
    sizes = rng.integers(3, 9, max(1, int(n * 0.001)))
    episode, ms = _episodes(rng, cfg, sizes, (3, 20))
    card = rng.choice(n_cards, len(sizes), p=world.activity)[episode]
    merchant = rng.choice(world.online_friendly, len(sizes))[episode]
    batches.append(
        Batch(card, merchant, ms, rng.uniform(10, 200, len(card)),
              np.full(len(card), ONLINE), _label("small_topups", len(card)))
    )  # fmt: skip

    rest = max(0, n - sum(len(b.card) for b in batches))
    card = rng.choice(n_cards, rest, p=world.activity)
    ms = _times(rng, cfg, rest)
    favourite = world.favourites[card, rng.integers(0, world.favourites.shape[1], rest)]
    merchant = np.where(rng.random(rest) < 0.7, favourite, rng.choice(world.domestic, rest))
    scenario = _label("normal", rest)

    # Holidays abroad: about 8% of cards spend 3 to 10 days in another country.
    on_trip = rng.random(n_cards) < 0.08
    trip_start = to_ms(cfg.start) + rng.integers(0, cfg.days * DAY_MS, n_cards)
    trip_end = trip_start + rng.integers(3, 11, n_cards) * DAY_MS
    destination = rng.integers(0, len(FOREIGN), n_cards)
    abroad = on_trip[card] & (ms >= trip_start[card]) & (ms < trip_end[card])
    # One-off purchases from a foreign website.
    one_off = ~abroad & (rng.random(rest) < 0.002)
    country = np.where(abroad, destination[card], rng.integers(0, len(FOREIGN), rest))
    for i, code in enumerate(FOREIGN):
        here = (abroad | one_off) & (country == i)
        merchant[here] = rng.choice(world.abroad[code], int(here.sum()))
    scenario[abroad], scenario[one_off] = "travel", "foreign_website"

    amount = amounts_for(rng, world, card, merchant)
    # Genuine big purchases.
    big = rng.random(rest) < 0.004
    amount[big] *= rng.uniform(4, 15, int(big.sum()))
    scenario[big] = "large_purchase"
    channel = channels_for(rng, world, merchant)
    channel[one_off] = ONLINE
    batches.append(Batch(card, merchant, ms, amount, channel, scenario))
    return batches


def _fraud(rng: np.random.Generator, world: World, cfg: HistoryConfig, n: int) -> list[Batch]:
    """Planted fraud. Episode sizes and amounts overlap with legitimate behaviour."""
    size_range = {
        "card_testing": (4, 15),
        "high_amount": (1, 3),
        "unusual_country": (1, 4),
        "merchant_burst": (5, 15),
    }
    span = {
        "card_testing": (2, 10),
        "high_amount": (1, 30),
        "unusual_country": (5, 240),
        "merchant_burst": (15, 60),
    }
    batches = []
    for name in FRAUD_SCENARIOS:
        target = max(1, round(n * FRAUD_SHARE[name]))
        low, high = size_range[name]
        sizes = rng.integers(low, high + 1, target)
        sizes = sizes[: int(np.searchsorted(np.cumsum(sizes), target)) + 1]
        episode, ms = _episodes(rng, cfg, sizes, span[name])
        m = len(episode)
        card = rng.integers(0, cfg.n_cards, len(sizes))[episode]
        channel = np.full(m, ONLINE)
        if name == "card_testing":
            merchant = rng.choice(world.online_friendly, len(sizes))[episode]
            amount = rng.uniform(1, 150, m)
        elif name == "high_amount":
            merchant = rng.choice(world.domestic, m)
            amount = amounts_for(rng, world, card, merchant) * rng.uniform(4, 20, m)
            channel = channels_for(rng, world, merchant)
        elif name == "unusual_country":
            code = rng.integers(0, len(FOREIGN), len(sizes))[episode]
            merchant = np.array([rng.choice(world.abroad[FOREIGN[c]]) for c in code])
            amount = amounts_for(rng, world, card, merchant) * rng.uniform(1, 5, m)
            channel = channels_for(rng, world, merchant)
        else:
            merchant = rng.choice(world.domestic, m)
            amount = amounts_for(rng, world, card, merchant) * rng.uniform(0.8, 3, m)
            channel = channels_for(rng, world, merchant)
        batches.append(Batch(card, merchant, ms, amount, channel, _label(name, m)))
    return batches


def make_uuids(rng: np.random.Generator, n: int) -> list[str]:
    raw = rng.bytes(16 * n)
    return [str(uuid.UUID(bytes=raw[i : i + 16], version=4)) for i in range(0, 16 * n, 16)]


def generate_history(cfg: HistoryConfig) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Returns (transactions, labels, scenarios), ordered by event time."""
    world = build_world(cfg.seed, cfg.n_cards)
    rng = np.random.default_rng([cfg.seed, 2])
    n_fraud = round(cfg.n_payments * cfg.fraud_rate)
    batches = _fraud(rng, world, cfg, n_fraud)
    fraud_made = sum(len(b.card) for b in batches)
    batches += _legitimate(rng, world, cfg, cfg.n_payments - fraud_made)

    ms = np.concatenate([b.ms for b in batches])
    order = np.argsort(ms, kind="stable")
    ms = ms[order]
    merchant = np.concatenate([b.merchant for b in batches])[order]
    card = np.concatenate([b.card for b in batches])[order]
    paise = np.maximum(np.round(np.concatenate([b.amount for b in batches])[order] * 100), 100)
    scenario = np.concatenate([b.scenario for b in batches])[order]
    ids = make_uuids(rng, len(ms))

    transactions = pd.DataFrame(
        {
            "transaction_id": ids,
            "card_id": world.card_ids[card],
            "merchant_id": world.merchant_ids[merchant],
            "merchant_category": np.array(MERCHANT_CATEGORIES)[world.merchant_category[merchant]],
            "amount_minor": paise.astype(np.int64),
            "currency": "INR",
            "country": world.merchant_country[merchant],
            "channel": CHANNELS[np.concatenate([b.channel for b in batches])[order]],
            "event_time": pd.to_datetime(ms, unit="ms", utc=True),
            "schema_version": SCHEMA_VERSION,
        }
    )
    is_fraud = np.isin(scenario, FRAUD_SCENARIOS)
    # Chargebacks take days; a payment is only cleared once the dispute window closes.
    delay_days = np.where(is_fraud, rng.uniform(2, 20, len(ms)), 21.0)
    labels = pd.DataFrame(
        {
            "transaction_id": ids,
            "is_fraud": is_fraud,
            "label_time": pd.to_datetime(
                ms + (delay_days * DAY_MS).astype(np.int64), unit="ms", utc=True
            ),
        }
    )
    return transactions, labels, pd.DataFrame({"transaction_id": ids, "scenario": scenario})


TRANSACTION_SCHEMA = pa.schema(
    [
        ("transaction_id", pa.string()),
        ("card_id", pa.string()),
        ("merchant_id", pa.string()),
        ("merchant_category", pa.string()),
        ("amount", pa.decimal128(12, 2)),
        ("currency", pa.string()),
        ("country", pa.string()),
        ("channel", pa.string()),
        ("event_time", pa.timestamp("ms", tz="UTC")),
        ("schema_version", pa.int32()),
    ]
)


def write_history(cfg: HistoryConfig, out: Path) -> None:
    transactions, labels, scenarios = generate_history(cfg)
    out.mkdir(parents=True, exist_ok=True)
    amount = pa.array(transactions["amount_minor"]).cast(pa.decimal128(19, 0))
    scaled = pa.compute.multiply(amount, pa.scalar("0.01").cast(pa.decimal128(3, 2)))
    columns = {
        name: scaled if name == "amount" else pa.array(transactions[name])
        for name in TRANSACTION_SCHEMA.names
    }
    table = pa.table(columns).cast(TRANSACTION_SCHEMA)
    pq.write_table(table, out / "transactions.parquet")
    pq.write_table(pa.Table.from_pandas(labels, preserve_index=False), out / "labels.parquet")
    pq.write_table(pa.Table.from_pandas(scenarios, preserve_index=False), out / "scenarios.parquet")
    print(
        f"wrote {len(transactions):,} payments for {transactions['card_id'].nunique():,} cards, "
        f"{labels['is_fraud'].mean():.3%} fraud, to {out}"
    )


def main() -> None:
    default = HistoryConfig()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=Path("data/history"))
    parser.add_argument("--seed", type=int, default=default.seed)
    parser.add_argument("--cards", type=int, default=default.n_cards)
    parser.add_argument("--payments", type=int, default=default.n_payments)
    args = parser.parse_args()
    cfg = HistoryConfig(seed=args.seed, n_cards=args.cards, n_payments=args.payments)
    write_history(cfg, args.out)


if __name__ == "__main__":
    main()
