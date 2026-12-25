"""Card state and features. The API, the pipeline and training all use this module.

State is a set of per-minute buckets. Windows are summed when a payment is scored, so a
count never goes stale just because a card was quiet. Every part of the state is a sum, a
maximum or a set, so events that arrive in a different order still give the same state.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from enum import StrEnum
from typing import NamedTuple

from core.schemas import MERCHANT_CATEGORIES, Channel, Payment

MINUTE_MS = 60_000
ALLOWED_LATENESS_MS = 10 * MINUTE_MS

# Longest window plus allowed lateness, so a slightly late event still sees a full window.
RETENTION_MINUTES = 24 * 60 + 15
MERCHANT_RETENTION_MINUTES = 60 + 15

# "No previous payment" and "a very long time ago" both read as this value.
MAX_GAP_MINUTES = 30 * 24 * 60.0

NUMERIC_FEATURES = (
    "count_10m",
    "count_1h",
    "count_24h",
    "amount_10m",
    "amount_1h",
    "amount_24h",
    "distinct_merchants_1h",
    "amount_vs_avg",
    "minutes_since_prev",
    "is_new_country",
    "hour_of_day",
)
CHANNEL_FEATURES = tuple(f"channel_{c.value}" for c in Channel)
CATEGORY_FEATURES = tuple(f"category_{c}" for c in MERCHANT_CATEGORIES)
FEATURE_NAMES = NUMERIC_FEATURES + CHANNEL_FEATURES + CATEGORY_FEATURES


class FeatureInput(NamedTuple):
    """The parts of a payment that features and state need."""

    transaction_id: str
    event_ms: int
    amount_minor: int
    merchant_id: str
    merchant_category: str
    country: str
    channel: str

    @classmethod
    def from_payment(cls, p: Payment) -> FeatureInput:
        return cls(
            str(p.transaction_id),
            p.event_ms,
            p.amount_minor,
            p.merchant_id,
            p.merchant_category,
            p.country,
            p.channel.value,
        )


class ApplyResult(StrEnum):
    APPLIED = "applied"
    DUPLICATE = "duplicate"
    LATE = "late"
    EXPIRED = "expired"
    UNREADABLE = "unreadable_state"


@dataclass(slots=True)
class Bucket:
    count: int = 0
    amount_minor: int = 0
    merchants: set[str] = field(default_factory=set)


@dataclass(slots=True)
class CardState:
    """Everything remembered about one card."""

    total_count: int = 0
    total_minor: int = 0
    last_event_ms: int = -1
    countries: set[str] = field(default_factory=set)
    buckets: dict[int, Bucket] = field(default_factory=dict)
    # Recently applied transaction IDs and their minute. Stored with the state so that
    # "already counted?" and "count it" are one atomic write.
    recent_ids: dict[str, int] = field(default_factory=dict)

    def apply(self, x: FeatureInput) -> ApplyResult:
        """Add one payment. Applying the same payment again changes nothing."""
        if x.transaction_id in self.recent_ids:
            return ApplyResult.DUPLICATE
        minute = x.event_ms // MINUTE_MS
        if minute < self.last_event_ms // MINUTE_MS - RETENTION_MINUTES:
            # Its ID may have been forgotten already, so it can't be told from a duplicate.
            return ApplyResult.EXPIRED

        bucket = self.buckets.setdefault(minute, Bucket())
        bucket.count += 1
        bucket.amount_minor += x.amount_minor
        bucket.merchants.add(x.merchant_id)
        self.recent_ids[x.transaction_id] = minute
        self.total_count += 1
        self.total_minor += x.amount_minor
        self.countries.add(x.country)
        self.last_event_ms = max(self.last_event_ms, x.event_ms)
        self._prune()
        return ApplyResult.APPLIED

    def _prune(self) -> None:
        newest = self.last_event_ms // MINUTE_MS
        cutoff = newest - RETENTION_MINUTES
        for minute in [m for m in self.buckets if m < cutoff]:
            del self.buckets[minute]
        for key in [k for k, m in self.recent_ids.items() if m < cutoff]:
            del self.recent_ids[key]
        for minute, bucket in self.buckets.items():
            if bucket.merchants and minute < newest - MERCHANT_RETENTION_MINUTES:
                bucket.merchants = set()

    def to_bytes(self) -> bytes:
        """Stored as one opaque value: Firestore would otherwise index every bucket."""
        return json.dumps(
            {
                "v": 1,
                "n": self.total_count,
                "sum": self.total_minor,
                "last": self.last_event_ms,
                "countries": sorted(self.countries),
                "buckets": [
                    [m, b.count, b.amount_minor, sorted(b.merchants)]
                    for m, b in sorted(self.buckets.items())
                ],
                "ids": sorted(self.recent_ids.items()),
            },
            separators=(",", ":"),
        ).encode()

    @classmethod
    def from_bytes(cls, raw: bytes) -> CardState:
        d = json.loads(raw)
        if d["v"] != 1:
            raise ValueError(f"unknown card state version {d['v']}")
        return cls(
            total_count=d["n"],
            total_minor=d["sum"],
            last_event_ms=d["last"],
            countries=set(d["countries"]),
            buckets={m: Bucket(c, a, set(ms)) for m, c, a, ms in d["buckets"]},
            recent_ids=dict(d["ids"]),
        )


def compute_features(state: CardState, x: FeatureInput) -> dict[str, float]:
    """Features for a payment, from state that does not yet include it.

    Windows are whole minutes: "last 10 minutes" is the current minute so far plus the nine
    before it. Buckets later than the payment are ignored.
    """
    now = x.event_ms // MINUTE_MS
    count_10m = count_1h = count_24h = 0
    amount_10m = amount_1h = amount_24h = 0
    merchants: set[str] = set()
    for minute, b in state.buckets.items():
        age = now - minute
        if not 0 <= age < 24 * 60:
            continue
        count_24h += b.count
        amount_24h += b.amount_minor
        if age < 60:
            count_1h += b.count
            amount_1h += b.amount_minor
            merchants |= b.merchants
            if age < 10:
                count_10m += b.count
                amount_10m += b.amount_minor

    if state.total_count:
        ratio = x.amount_minor * state.total_count / state.total_minor
        gap = min(max(x.event_ms - state.last_event_ms, 0) / MINUTE_MS, MAX_GAP_MINUTES)
        new_country = float(x.country not in state.countries)
    else:
        # A card with no history is neutral rather than suspicious.
        ratio, gap, new_country = 1.0, MAX_GAP_MINUTES, 0.0

    return {
        "count_10m": float(count_10m),
        "count_1h": float(count_1h),
        "count_24h": float(count_24h),
        "amount_10m": amount_10m / 100,
        "amount_1h": amount_1h / 100,
        "amount_24h": amount_24h / 100,
        "distinct_merchants_1h": float(len(merchants)),
        "amount_vs_avg": ratio,
        "minutes_since_prev": gap,
        "is_new_country": new_country,
        "hour_of_day": float(x.event_ms // 3_600_000 % 24),
        **{f"channel_{c.value}": float(x.channel == c.value) for c in Channel},
        **{f"category_{c}": float(x.merchant_category == c) for c in MERCHANT_CATEGORIES},
    }


def vectorize(features: dict[str, float]) -> list[float]:
    """Feature values in the one order the model is trained and served with."""
    return [features[name] for name in FEATURE_NAMES]
