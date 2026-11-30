"""Sends events to Kafka. The only producer-side module that imports a Kafka client."""

from collections.abc import Iterable

from confluent_kafka import Producer

from fraudpulse.producer.wire import encode
from fraudpulse.schema import TransactionEvent

FLUSH_TIMEOUT_S = 30


def make_producer(bootstrap_servers: str) -> Producer:
    # Idempotence: if a send is retried, Kafka drops the duplicate and keeps the order.
    return Producer({"bootstrap.servers": bootstrap_servers, "enable.idempotence": True})


def publish(producer: Producer, topic: str, events: Iterable[TransactionEvent]) -> int:
    """Send every event, keyed by account. Returns how many were delivered.

    Raises RuntimeError if any message was rejected or is still unsent after the flush.
    """
    errors: list[object] = []
    delivered = 0

    def on_delivery(error, _message) -> None:
        nonlocal delivered
        if error is None:
            delivered += 1
        else:
            errors.append(error)

    for event in events:
        key, value = encode(event)
        while True:
            try:
                producer.produce(topic, key=key, value=value, on_delivery=on_delivery)
                break
            except BufferError:
                # The local send queue is full. Let it drain, then try again.
                producer.poll(0.5)
        producer.poll(0)

    unsent = producer.flush(FLUSH_TIMEOUT_S)
    if errors:
        raise RuntimeError(f"{len(errors)} messages were rejected, first error: {errors[0]}")
    if unsent:
        raise RuntimeError(f"{unsent} messages were not sent within {FLUSH_TIMEOUT_S}s")
    return delivered
