import json
from datetime import UTC, datetime, timedelta

import pytest
from pydantic import ValidationError

from fraudpulse.producer.generator import generate_dataset
from fraudpulse.producer.wire import decode, encode

START = datetime(2026, 12, 1, tzinfo=UTC)


def events():
    return generate_dataset(
        seed=5,
        account_count=30,
        event_count=500,
        start=START,
        span=timedelta(days=7),
        attacks_per_type=3,
        trips=3,
    ).events


def test_every_event_survives_encode_then_decode():
    for event in events():
        _key, value = encode(event)

        assert decode(value) == event


def test_key_is_the_account_id():
    event = events()[0]

    key, _value = encode(event)

    assert key == event.account_id.encode()


def payload() -> dict:
    _key, value = encode(events()[0])
    return json.loads(value)


@pytest.mark.parametrize(
    "change",
    [
        {"schema_version": 2},
        {"amount_minor": "100"},
        {"currency": "USD"},
        {"unexpected_field": "x"},
    ],
)
def test_decode_rejects_a_message_that_breaks_the_contract(change):
    broken = {**payload(), **change}

    with pytest.raises(ValidationError):
        decode(json.dumps(broken).encode())


def test_decode_rejects_a_message_with_a_missing_field():
    broken = payload()
    del broken["account_id"]

    with pytest.raises(ValidationError):
        decode(json.dumps(broken).encode())
