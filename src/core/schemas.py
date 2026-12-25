"""Event contracts. Labels are deliberately a separate type: they never travel with a payment."""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime
from decimal import Decimal
from enum import StrEnum
from typing import Annotated, Literal
from uuid import UUID

from pydantic import AfterValidator, AwareDatetime, BaseModel, ConfigDict, Field, field_serializer

SCHEMA_VERSION = 1

MERCHANT_CATEGORIES = (
    "grocery",
    "fuel",
    "restaurant",
    "electronics",
    "travel",
    "fashion",
    "utilities",
    "entertainment",
    "health",
    "jewellery",
    "gaming",
    "cash",
)


class Channel(StrEnum):
    ONLINE = "online"
    IN_STORE = "in_store"
    ATM = "atm"


class Decision(StrEnum):
    APPROVE = "approve"
    REVIEW = "review"
    BLOCK = "block"


def _to_utc(value: datetime) -> datetime:
    return value.astimezone(UTC)


UtcDatetime = Annotated[AwareDatetime, AfterValidator(_to_utc)]


class Payment(BaseModel):
    """A payment as sent by the client."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    transaction_id: UUID
    # The prefix makes it impossible to send a real card number by mistake.
    card_id: str = Field(pattern=r"^card_[a-z0-9]{1,32}$")
    merchant_id: str = Field(pattern=r"^[A-Za-z0-9_-]{1,64}$")
    merchant_category: str = Field(pattern=r"^[a-z_]{1,40}$")
    amount: Decimal = Field(gt=0, max_digits=12, decimal_places=2)
    currency: Literal["INR"]
    country: str = Field(pattern=r"^[A-Z]{2}$")
    channel: Channel
    event_time: UtcDatetime
    schema_version: Literal[1]

    @field_serializer("amount", when_used="json")
    def _amount_as_text(self, value: Decimal) -> str:
        return f"{value:.2f}"

    @property
    def event_ms(self) -> int:
        return to_ms(self.event_time)

    @property
    def amount_minor(self) -> int:
        """Amount in paise. Integers keep running totals exact whatever the arrival order."""
        return int(self.amount * 100)

    def fingerprint(self) -> str:
        """Identifies the payment's content, so an ID reused for another payment is caught."""
        payload = self.model_dump_json(include=set(Payment.model_fields))
        return hashlib.sha256(payload.encode()).hexdigest()


class ScoredEvent(Payment):
    """A payment plus the decision made on it. This is the audit record."""

    # None only when card state could not be read and the payment was sent to review.
    fraud_score: float | None = Field(ge=0, le=1)
    decision: Decision
    model_version: str = Field(min_length=1)
    scored_at: UtcDatetime


def to_ms(value: datetime) -> int:
    delta = value - datetime(1970, 1, 1, tzinfo=UTC)
    return (delta.days * 86_400 + delta.seconds) * 1000 + delta.microseconds // 1000


def from_ms(value: int) -> datetime:
    seconds, millis = divmod(value, 1000)
    return datetime.fromtimestamp(seconds, UTC).replace(microsecond=millis * 1000)
