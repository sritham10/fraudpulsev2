"""Contract test through a real broker: what the producer writes, a consumer can read.

Needs Kafka running:  docker compose up -d
Skipped automatically when no broker answers, so CI and quick local runs stay green.
"""

import os
import time
import uuid
from collections import defaultdict
from datetime import UTC, datetime, timedelta

import pytest
from confluent_kafka import Consumer, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from fraudpulse.producer.generator import generate_dataset
from fraudpulse.producer.kafka_publisher import make_producer, publish
from fraudpulse.producer.wire import decode

pytestmark = pytest.mark.integration

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
PARTITIONS = 3
CONSUME_TIMEOUT_S = 30


@pytest.fixture(scope="module")
def admin():
    client = AdminClient({"bootstrap.servers": BOOTSTRAP})
    try:
        client.list_topics(timeout=5)
    except KafkaException:
        pytest.skip(f"no Kafka broker at {BOOTSTRAP} (start one with: docker compose up -d)")
    return client


@pytest.fixture(scope="module")
def topic(admin):
    name = f"contract-test-{uuid.uuid4().hex[:8]}"
    for future in admin.create_topics([NewTopic(name, num_partitions=PARTITIONS)]).values():
        future.result()
    yield name
    admin.delete_topics([name])


@pytest.fixture(scope="module")
def sent(topic):
    return generate_dataset(
        seed=11,
        account_count=30,
        event_count=300,
        start=datetime(2026, 12, 1, tzinfo=UTC),
        span=timedelta(days=7),
        attacks_per_type=3,
        trips=3,
    ).events


@pytest.fixture(scope="module")
def received(topic, sent):
    publish(make_producer(BOOTSTRAP), topic, sent)

    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": f"contract-{uuid.uuid4().hex[:8]}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([topic])
    got = []
    deadline = time.monotonic() + CONSUME_TIMEOUT_S
    try:
        while len(got) < len(sent) and time.monotonic() < deadline:
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                raise KafkaException(message.error())
            got.append((message.partition(), decode(message.value())))
    finally:
        consumer.close()
    return got


def test_every_event_comes_back_and_still_matches_the_schema(sent, received):
    assert sorted(e.transaction_id for _p, e in received) == sorted(e.transaction_id for e in sent)
    assert {e for _p, e in received} == set(sent)


def test_each_accounts_events_stay_on_one_partition_in_order(sent, received):
    partitions = defaultdict(set)
    order = defaultdict(list)
    for partition, event in received:
        partitions[event.account_id].add(partition)
        order[event.account_id].append(event.transaction_id)

    expected = defaultdict(list)
    for event in sent:
        expected[event.account_id].append(event.transaction_id)

    assert all(len(p) == 1 for p in partitions.values())
    assert order == expected


def test_the_topics_partitions_are_all_in_use(received):
    assert len({partition for partition, _e in received}) == PARTITIONS
