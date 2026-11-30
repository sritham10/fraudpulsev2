import csv

import pytest

from fakes import FakeProducer
from fraudpulse.producer import cli
from fraudpulse.producer.wire import decode

SMALL = ["--accounts", "30", "--events", "200", "--attacks-per-type", "3", "--trips", "3"]


@pytest.fixture
def fake(monkeypatch):
    producer = FakeProducer()
    monkeypatch.setattr(cli, "make_producer", lambda _servers: producer)
    return producer


def test_sends_every_event_and_writes_the_answer_files(fake, tmp_path, capsys):
    cli.main([*SMALL, "--truth-dir", str(tmp_path)])

    with (tmp_path / "fraud_labels.csv").open() as f:
        labels = list(csv.DictReader(f))
    assert len(fake.sent) == len(labels) > 200
    assert {topic for topic, _k, _v in fake.sent} == {"transactions"}
    assert "Sent" in capsys.readouterr().out


def test_events_sent_to_kafka_carry_no_answers(fake, tmp_path):
    cli.main([*SMALL, "--truth-dir", str(tmp_path)])

    for _topic, _key, value in fake.sent:
        assert not {"label", "fraud_type", "clean_merchant"} & set(decode(value).model_dump())


def test_same_seed_sends_identical_messages(monkeypatch, tmp_path):
    runs = []
    for _ in range(2):
        producer = FakeProducer()
        monkeypatch.setattr(cli, "make_producer", lambda _servers, p=producer: p)
        cli.main([*SMALL, "--seed", "5", "--truth-dir", str(tmp_path)])
        runs.append(producer.sent)

    assert runs[0] == runs[1]


def test_topic_and_bootstrap_can_be_chosen(monkeypatch, tmp_path):
    seen = {}
    producer = FakeProducer()

    def fake_make_producer(servers):
        seen["servers"] = servers
        return producer

    monkeypatch.setattr(cli, "make_producer", fake_make_producer)

    cli.main(
        [*SMALL, "--topic", "other", "--bootstrap", "kafka:1234", "--truth-dir", str(tmp_path)]
    )

    assert seen["servers"] == "kafka:1234"
    assert {topic for topic, _k, _v in producer.sent} == {"other"}
