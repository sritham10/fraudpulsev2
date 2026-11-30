import ast
import itertools
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID

import fraudpulse.rules
from fraudpulse.rules.engine import amount_anomaly, evaluate, impossible_travel, velocity
from fraudpulse.schema import TransactionEvent

T0 = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)
DELHI = (28.6139, 77.2090)
DELHI_SUBURB = (28.6500, 77.2500)  # about 5 km from DELHI
MUMBAI = (19.0760, 72.8777)
CHENNAI = (13.0827, 80.2707)
BENGALURU = (12.9716, 77.5946)  # about 290 km from CHENNAI
RUPEES = 100  # amounts are in paise
_ids = itertools.count(1)


def ev(seconds=0, *, account="acct_1", rupees=500, city=DELHI):
    """One transaction `seconds` after T0."""
    return TransactionEvent(
        transaction_id=UUID(int=next(_ids)),
        account_id=account,
        event_time=T0 + timedelta(seconds=seconds),
        amount_minor=rupees * RUPEES,
        currency="INR",
        merchant_descriptor="TEST",
        country="IN",
        lat=city[0],
        lon=city[1],
        device_id="dev_1",
    )


def minutes(n):
    return n * 60


def hours(n):
    return n * 3600


# --- velocity: 4 or more transactions within 120 seconds, counting the current one -----------


def test_velocity_fires_on_the_fourth_transaction_in_a_burst():
    hit = velocity(ev(60), [ev(0), ev(20), ev(40)])

    assert hit is not None and hit.rule == "velocity"


def test_velocity_stays_quiet_on_the_third_transaction():
    assert velocity(ev(40), [ev(0), ev(20)]) is None


def test_velocity_window_includes_exactly_120_seconds_back():
    assert velocity(ev(120), [ev(0), ev(40), ev(80)]) is not None


def test_velocity_window_excludes_121_seconds_back():
    assert velocity(ev(121), [ev(0), ev(40), ev(80)]) is None


def test_velocity_stays_quiet_when_purchases_are_spread_out():
    past = [ev(minutes(10) * i) for i in range(3)]

    assert velocity(ev(minutes(10) * 3), past) is None


# --- impossible travel: more than 100 km, at more than 500 km/h, from the previous transaction --


def test_travel_fires_for_delhi_then_mumbai_twenty_minutes_later():
    hit = impossible_travel(ev(minutes(20), city=MUMBAI), [ev(0, city=DELHI)])

    assert hit is not None and hit.rule == "impossible_travel"


def test_travel_fires_for_the_closest_city_pair_at_the_longest_gap_we_generate():
    # Chennai to Bengaluru is the shortest jump in our data. 30 minutes is the longest gap.
    assert impossible_travel(ev(minutes(30), city=BENGALURU), [ev(0, city=CHENNAI)]) is not None


def test_travel_fires_when_two_far_apart_purchases_have_the_same_timestamp():
    assert impossible_travel(ev(0, city=MUMBAI), [ev(0, city=DELHI)]) is not None


def test_travel_stays_quiet_on_a_real_trip_with_a_long_gap():
    # Delhi in the morning, Mumbai that night: a flight.
    assert impossible_travel(ev(hours(14), city=MUMBAI), [ev(0, city=DELHI)]) is None


def test_travel_stays_quiet_during_a_multi_day_trip():
    # The negative case: far from home, but moving normally between purchases.
    trip = [ev(hours(14) + hours(7) * i, city=MUMBAI) for i in range(4)]
    home = ev(0, city=DELHI)
    for i, event in enumerate(trip):
        assert impossible_travel(event, [home, *trip[:i]]) is None


def test_travel_stays_quiet_for_a_short_hop_even_when_it_is_fast():
    assert impossible_travel(ev(minutes(10), city=DELHI_SUBURB), [ev(0, city=DELHI)]) is None


def test_travel_stays_quiet_with_no_history():
    assert impossible_travel(ev(0, city=MUMBAI), []) is None


def test_travel_compares_only_with_the_previous_transaction():
    # Mumbai three days ago is irrelevant: the last purchase was in Delhi ten minutes ago.
    past = [ev(-hours(72), city=MUMBAI), ev(-minutes(10), city=DELHI)]

    assert impossible_travel(ev(0, city=DELHI), past) is None


# --- amount anomaly: at least 20 times the account's median, after at least 5 transactions ----


def usual_history(count=10, rupees=500):
    return [ev(minutes(60) * i, rupees=rupees) for i in range(count)]


def test_amount_fires_for_a_purchase_far_above_the_usual():
    hit = amount_anomaly(ev(0, rupees=100_000), usual_history())

    assert hit is not None and hit.rule == "amount_anomaly"


def test_amount_stays_quiet_for_an_ordinary_purchase():
    assert amount_anomaly(ev(0, rupees=900), usual_history()) is None


def test_amount_threshold_is_exactly_twenty_times_the_median():
    assert amount_anomaly(ev(0, rupees=10_000), usual_history(rupees=500)) is not None
    assert amount_anomaly(ev(0, rupees=9_999), usual_history(rupees=500)) is None


def test_amount_needs_history_before_it_can_judge():
    assert amount_anomaly(ev(0, rupees=100_000), usual_history(count=4)) is None
    assert amount_anomaly(ev(0, rupees=100_000), usual_history(count=5)) is not None


def test_amount_uses_the_median_so_one_big_purchase_does_not_hide_the_next():
    past = usual_history(count=9) + [ev(minutes(600), rupees=200_000)]

    assert amount_anomaly(ev(0, rupees=50_000), past) is not None


# --- evaluate: runs every rule, and keeps only the history it should --------------------------


def test_evaluate_returns_nothing_for_an_ordinary_event():
    assert evaluate(ev(0), usual_history()) == []


def test_evaluate_reports_every_rule_that_fires():
    history = [ev(-10 * i, city=DELHI, rupees=500) for i in range(1, 6)]

    hits = evaluate(ev(0, city=MUMBAI, rupees=100_000), history)

    assert {h.rule for h in hits} == {"velocity", "impossible_travel", "amount_anomaly"}


def test_evaluate_ignores_other_accounts_history():
    others = [ev(-10 * i, account="acct_2") for i in range(1, 6)]

    assert evaluate(ev(0, account="acct_1"), others) == []


def test_evaluate_ignores_events_stamped_after_the_one_being_judged():
    late_arrivals = [ev(10 * i) for i in range(1, 6)]

    assert evaluate(ev(0), late_arrivals) == []


def test_evaluate_does_not_count_the_event_itself():
    event = ev(0)

    assert evaluate(event, [event, ev(-10), ev(-20)]) == []


def test_evaluate_sorts_the_history_itself():
    # Newest first, the wrong way round. The last purchase was Mumbai ten minutes ago.
    newest_first = [ev(-minutes(10), city=MUMBAI), ev(-hours(48), city=DELHI)]

    hits = evaluate(ev(0, city=DELHI), newest_first)

    assert [h.rule for h in hits] == ["impossible_travel"]


def test_evaluate_is_pure_it_changes_nothing_and_repeats_its_answer():
    history = [ev(-10 * i) for i in range(1, 5)]
    snapshot = list(history)
    event = ev(0)

    assert evaluate(event, history) == evaluate(event, history)
    assert history == snapshot


# --- the rules package must stay free of infrastructure ---------------------------------------

FORBIDDEN = {"confluent_kafka", "kafka", "pyspark", "boto3", "botocore"}


def imported_modules(path: Path):
    for node in ast.walk(ast.parse(path.read_text())):
        if isinstance(node, ast.Import):
            yield from (alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            yield node.module


def test_rules_package_imports_no_infrastructure():
    for path in Path(fraudpulse.rules.__file__).parent.glob("*.py"):
        for module in imported_modules(path):
            assert module.split(".")[0] not in FORBIDDEN, f"{path.name} imports {module}"
            assert not module.startswith("fraudpulse.producer"), f"{path.name} imports {module}"
