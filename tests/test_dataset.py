from collections import Counter, defaultdict
from datetime import UTC, datetime, timedelta

import pytest

from fraudpulse.geo import haversine_km
from fraudpulse.producer.generator import ANOMALY_RUPEES, VELOCITY_BURST_SIZE, generate_dataset
from fraudpulse.schema import TransactionEvent

START = datetime(2026, 12, 1, tzinfo=UTC)
WEEK = timedelta(days=7)
ATTACKS = 5
FAR_KM = 250


def dataset(seed: int = 7):
    return generate_dataset(
        seed=seed,
        account_count=50,
        event_count=2000,
        start=START,
        span=WEEK,
        attacks_per_type=ATTACKS,
        trips=5,
    )


def test_same_seed_gives_identical_dataset():
    assert dataset() == dataset()


def test_labels_point_at_real_events():
    data = dataset()

    assert set(data.labels) <= {e.transaction_id for e in data.events}


def test_each_fraud_type_has_the_expected_count():
    counts = Counter(dataset().labels.values())

    assert counts == {
        "velocity": ATTACKS * VELOCITY_BURST_SIZE,
        "impossible_travel": ATTACKS,
        "amount_anomaly": ATTACKS,
    }


def test_events_carry_no_label():
    # The pipeline must never see the answer: no label field exists on the event.
    assert not {"label", "is_fraud", "fraud_type"} & set(TransactionEvent.model_fields)


def test_velocity_bursts_are_fast():
    data = dataset()
    burst_times = defaultdict(list)
    for e in data.events:
        if data.labels.get(e.transaction_id) == "velocity":
            burst_times[e.account_id].append(e.event_time)

    for times in burst_times.values():
        assert len(times) == VELOCITY_BURST_SIZE
        assert max(times) - min(times) <= timedelta(minutes=2)


def test_impossible_travel_follows_a_genuine_purchase_far_away():
    data = dataset()
    for e in data.events:
        if data.labels.get(e.transaction_id) != "impossible_travel":
            continue
        genuine = [
            p
            for p in data.events
            if p.account_id == e.account_id
            and p.transaction_id not in data.labels
            and timedelta(0) < e.event_time - p.event_time <= timedelta(minutes=30)
            and haversine_km(p.lat, p.lon, e.lat, e.lon) > FAR_KM
        ]
        assert genuine


def test_amount_anomalies_dwarf_normal_spending():
    data = dataset()
    threshold = ANOMALY_RUPEES[0] * 100
    legit = [e.amount_minor for e in data.events if e.transaction_id not in data.labels]
    anomalies = [
        e.amount_minor for e in data.events if data.labels.get(e.transaction_id) == "amount_anomaly"
    ]

    assert all(a >= threshold for a in anomalies)
    assert max(legit) < threshold


def test_real_trips_never_look_like_impossible_travel():
    """The negative case: legitimate far moves always have a long gap (the flight)."""
    data = dataset()
    last = {}
    far_moves = 0
    for e in data.events:
        if e.transaction_id in data.labels:
            continue
        prev = last.get(e.account_id)
        if prev and haversine_km(prev.lat, prev.lon, e.lat, e.lon) > FAR_KM:
            far_moves += 1
            assert e.event_time - prev.event_time >= timedelta(hours=12)
        last[e.account_id] = e

    # Without real trips in the data, this test would pass for the wrong reason.
    assert far_moves >= 5


def test_a_window_too_short_for_trips_is_refused_clearly():
    with pytest.raises(ValueError, match="span must be longer"):
        generate_dataset(
            seed=1, account_count=50, event_count=100, start=START, span=timedelta(days=2), trips=5
        )


def test_a_short_window_is_fine_without_trips():
    data = generate_dataset(
        seed=1,
        account_count=50,
        event_count=100,
        start=START,
        span=timedelta(days=1),
        attacks_per_type=3,
        trips=0,
    )

    assert len(data.events) > 100
