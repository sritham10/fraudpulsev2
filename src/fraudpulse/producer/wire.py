"""The wire format: how one event becomes bytes on a Kafka topic, and back.

No Kafka client is imported here, so the format can be tested without a broker.

The message key is the account ID. Kafka sends every message with the same key to the
same partition, and keeps one partition in order, so each account's transactions are
always read back in the order they happened. The velocity and impossible-travel rules
depend on that.
"""

from fraudpulse.schema import TransactionEvent


def encode(event: TransactionEvent) -> tuple[bytes, bytes]:
    """Return (key, value) for one Kafka message."""
    return event.account_id.encode(), event.model_dump_json().encode()


def decode(value: bytes) -> TransactionEvent:
    """Parse a message value. Raises pydantic.ValidationError if it breaks the contract."""
    return TransactionEvent.model_validate_json(value)
