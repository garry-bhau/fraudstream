from decimal import Decimal

import pytest
from pydantic import ValidationError

from conftest import payment_dict
from core.schemas import Payment, ScoredEvent, from_ms, to_ms


def test_valid_payment_is_normalised_to_utc():
    p = Payment.model_validate(payment_dict(event_time="2026-09-01T17:30:00+05:30"))
    assert p.event_time.isoformat() == "2026-09-01T12:00:00+00:00"
    assert p.amount_minor == 25_000


@pytest.mark.parametrize(
    "change",
    [
        {"amount": "0"},
        {"amount": "-5"},
        {"amount": "1.234"},
        {"amount": "NaN"},
        {"currency": "USD"},
        {"country": "India"},
        {"channel": "phone"},
        {"card_id": "4111111111111111"},
        {"transaction_id": "not-a-uuid"},
        {"event_time": "2026-09-01T12:00:00"},  # no time zone
        {"schema_version": 2},
        {"is_fraud": True},  # labels must never travel with a payment
    ],
)
def test_bad_payment_is_rejected(change):
    with pytest.raises(ValidationError):
        Payment.model_validate(payment_dict(**change))


@pytest.mark.parametrize("field", list(Payment.model_fields))
def test_every_field_is_required(field):
    body = payment_dict()
    del body[field]
    with pytest.raises(ValidationError):
        Payment.model_validate(body)


def test_no_event_type_can_carry_a_label():
    for model in (Payment, ScoredEvent):
        assert not {"is_fraud", "label_time", "scenario"} & set(model.model_fields)


def test_json_number_amount_is_exact():
    p = Payment.model_validate_json(
        Payment.model_validate(payment_dict()).model_dump_json().replace('"250.00"', "19.99")
    )
    assert p.amount == Decimal("19.99")


def test_fingerprint_changes_only_with_content(make_payment):
    assert make_payment().fingerprint() == make_payment(amount="250.0").fingerprint()
    assert make_payment().fingerprint() != make_payment(amount="250.01").fingerprint()


def test_millisecond_round_trip(make_payment):
    p = make_payment(event_time="2026-09-01T12:00:00.123Z")
    assert from_ms(to_ms(p.event_time)) == p.event_time
