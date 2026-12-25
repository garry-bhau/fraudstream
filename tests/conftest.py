from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

import pytest

from core.features import FeatureInput
from core.schemas import Payment, to_ms

T0 = datetime(2026, 9, 1, 12, 0, tzinfo=UTC)
T0_MS = to_ms(T0)


def payment_dict(n: int = 1, **changes: Any) -> dict[str, Any]:
    return {
        "transaction_id": str(UUID(int=n)),
        "card_id": "card_000001",
        "merchant_id": "m_00001",
        "merchant_category": "grocery",
        "amount": "250.00",
        "currency": "INR",
        "country": "IN",
        "channel": "in_store",
        "event_time": T0.isoformat(),
        "schema_version": 1,
    } | changes


@pytest.fixture
def make_payment() -> Callable[..., Payment]:
    return lambda n=1, **changes: Payment.model_validate(payment_dict(n, **changes))


def feature_input(n: int = 1, minute: float = 0, **changes: Any) -> FeatureInput:
    base = FeatureInput(
        transaction_id=f"t{n}",
        event_ms=T0_MS + int(minute * 60_000),
        amount_minor=10_000,
        merchant_id="m_1",
        merchant_category="grocery",
        country="IN",
        channel="in_store",
    )
    return base._replace(**changes)
