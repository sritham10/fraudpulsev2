from datetime import UTC, datetime, timedelta

import pytest

from fraudpulse.producer.generator import generate_dataset
from fraudpulse.producer.kafka_publisher import publish
from fraudpulse.producer.wire import decode

START = datetime(2026, 12, 1, tzinfo=UTC)


class FakeProducer:
    """Stands in for the Kafka producer, so the sending logic is tested without a broker."""

    def __init__(self, buffer_full_once=False, delivery_error=None, unsent=0):
        self.buffer_full_once = buffer_full_once
        self.delivery_error = delivery_error
        self.unsent = unsent
        self.sent = []

    def produce(self, topic, key, value, on_delivery):
        if self.buffer_full_once:
            self.buffer_full_once = False
            raise BufferError("local queue is full")
        self.sent.append((topic, key, value))
        on_delivery(self.delivery_error, None)

    def poll(self, timeout):
        return 0

    def flush(self, timeout):
        return self.unsent


def events():
    return generate_dataset(
        seed=9,
        account_count=20,
        event_count=100,
        start=START,
        span=timedelta(days=7),
        attacks_per_type=2,
        trips=2,
    ).events


def test_every_event_is_sent_to_the_topic_with_its_account_as_key():
    producer = FakeProducer()
    data = events()

    delivered = publish(producer, "transactions", data)

    assert delivered == len(data)
    assert [decode(value) for _topic, _key, value in producer.sent] == data
    assert {topic for topic, _key, _value in producer.sent} == {"transactions"}
    assert [key for _topic, key, _value in producer.sent] == [e.account_id.encode() for e in data]


def test_a_full_send_queue_is_waited_out_not_fatal():
    producer = FakeProducer(buffer_full_once=True)
    data = events()

    assert publish(producer, "transactions", data) == len(data)


def test_a_rejected_message_raises():
    producer = FakeProducer(delivery_error="broker said no")

    with pytest.raises(RuntimeError, match="rejected"):
        publish(producer, "transactions", events())


def test_messages_still_unsent_after_the_flush_raise():
    producer = FakeProducer(unsent=3)

    with pytest.raises(RuntimeError, match="not sent"):
        publish(producer, "transactions", events())
