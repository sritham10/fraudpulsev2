from collections import defaultdict
from datetime import UTC, datetime, timedelta

from fraudpulse.producer.generator import LOCAL_JITTER_DEG, generate_normal

START = datetime(2026, 12, 1, tzinfo=UTC)
DAY = timedelta(days=1)


def generate(seed: int = 42):
    return generate_normal(seed=seed, account_count=20, event_count=500, start=START, span=DAY)


def test_generates_the_requested_number_of_events():
    assert len(generate()) == 500


def test_same_seed_gives_identical_events():
    assert generate(seed=1) == generate(seed=1)


def test_different_seed_gives_different_events():
    assert generate(seed=1) != generate(seed=2)


def test_events_are_sorted_and_inside_the_window():
    times = [event.event_time for event in generate()]

    assert times == sorted(times)
    assert all(START <= t < START + DAY for t in times)


def test_normal_purchases_stay_near_home():
    points = defaultdict(list)
    for event in generate():
        points[event.account_id].append((event.lat, event.lon))

    for account_points in points.values():
        lats = [lat for lat, _ in account_points]
        lons = [lon for _, lon in account_points]
        assert max(lats) - min(lats) <= 2 * LOCAL_JITTER_DEG
        assert max(lons) - min(lons) <= 2 * LOCAL_JITTER_DEG
