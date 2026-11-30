"""Run the rules over generated datasets and compare with the held-back answers.

Every test runs on ten different seeds, so none of them can pass by luck of one dataset.
"""

from collections import defaultdict
from datetime import UTC, datetime, timedelta

import pytest

from fraudpulse.producer.generator import VELOCITY_BURST_SIZE, generate_dataset
from fraudpulse.rules.engine import ANOMALY_MIN_HISTORY, evaluate

ATTACKS = 5


@pytest.fixture(scope="module", params=range(10), ids=lambda seed: f"seed{seed}")
def run(request):
    data = generate_dataset(
        seed=request.param,
        account_count=50,
        event_count=2000,
        start=datetime(2026, 12, 1, tzinfo=UTC),
        span=timedelta(days=7),
        attacks_per_type=ATTACKS,
        trips=5,
    )
    history = defaultdict(list)
    fired = {}  # transaction_id -> rule names that fired
    prior = {}  # transaction_id -> how many earlier transactions the account had
    for event in data.events:
        earlier = history[event.account_id]
        fired[event.transaction_id] = {h.rule for h in evaluate(event, earlier)}
        prior[event.transaction_id] = len(earlier)
        earlier.append(event)
    return data, fired, prior


def ids_labelled(data, kind):
    return [tid for tid, label in data.labels.items() if label == kind]


def test_every_injected_impossible_travel_is_caught(run):
    data, fired, _prior = run
    ids = ids_labelled(data, "impossible_travel")

    assert len(ids) == ATTACKS
    assert all("impossible_travel" in fired[tid] for tid in ids)


def test_injected_amount_anomalies_are_caught_once_the_account_has_history(run):
    data, fired, prior = run
    ids = ids_labelled(data, "amount_anomaly")

    assert len(ids) == ATTACKS
    for tid in ids:
        if prior[tid] >= ANOMALY_MIN_HISTORY:
            assert "amount_anomaly" in fired[tid]
        else:
            # Known blind spot of v1: no history, no judgement.
            assert "amount_anomaly" not in fired[tid]


def test_every_velocity_burst_is_flagged_from_its_fourth_transaction_at_the_latest(run):
    data, fired, _prior = run
    bursts = defaultdict(list)
    for event in data.events:
        if data.labels.get(event.transaction_id) == "velocity":
            bursts[event.account_id].append(event.transaction_id)

    assert len(bursts) == ATTACKS
    for ids in bursts.values():
        assert len(ids) == VELOCITY_BURST_SIZE
        assert all("velocity" in fired[tid] for tid in ids[3:])


def test_real_trips_are_never_flagged_as_impossible_travel(run):
    # Accounts hit by injected travel fraud are left out: their next genuine purchase can
    # look odd next to the fraud, which is a known limit of comparing with the last event.
    data, fired, _prior = run
    victims = {
        e.account_id
        for e in data.events
        if data.labels.get(e.transaction_id) == "impossible_travel"
    }
    for event in data.events:
        if event.account_id not in victims:
            assert "impossible_travel" not in fired[event.transaction_id]


def test_ordinary_traffic_rarely_triggers_anything(run):
    data, fired, _prior = run
    legit = [tid for tid in fired if tid not in data.labels]
    false_alarms = [tid for tid in legit if fired[tid]]

    assert len(false_alarms) / len(legit) < 0.01
