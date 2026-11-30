"""Rule engine v1: three fraud rules as pure functions.

No Kafka, Spark or AWS in here. A rule takes the event being judged and that account's
earlier events, and returns a hit or None. Whoever calls the engine (a test today, a Spark
job later) keeps the history. That is what lets the same code run in a unit test, a
streaming job and a backtest.
"""

import math
import statistics
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import timedelta

from fraudpulse.geo import haversine_km
from fraudpulse.schema import TransactionEvent

# Velocity: this many transactions within the window, counting the current one.
VELOCITY_WINDOW_SECONDS = 120
VELOCITY_MIN_COUNT = 4

# Impossible travel: farther than this, and faster than this, is not a person travelling.
TRAVEL_MIN_KM = 100
TRAVEL_MAX_KMH = 500

# Amount anomaly: needs some history, then flags amounts this many times the usual.
ANOMALY_MIN_HISTORY = 5
ANOMALY_MULTIPLE = 20


@dataclass(frozen=True)
class RuleHit:
    rule: str
    reason: str


def velocity(event: TransactionEvent, past: Sequence[TransactionEvent]) -> RuleHit | None:
    """Too many transactions too fast: a stolen card being tested."""
    window_start = event.event_time - timedelta(seconds=VELOCITY_WINDOW_SECONDS)
    count = 1 + sum(1 for earlier in past if earlier.event_time >= window_start)
    if count >= VELOCITY_MIN_COUNT:
        return RuleHit("velocity", f"{count} transactions within {VELOCITY_WINDOW_SECONDS}s")
    return None


def impossible_travel(event: TransactionEvent, past: Sequence[TransactionEvent]) -> RuleHit | None:
    """Two places too far apart for the time between them."""
    if not past:
        return None
    previous = past[-1]
    km = haversine_km(previous.lat, previous.lon, event.lat, event.lon)
    if km < TRAVEL_MIN_KM:
        return None
    hours = (event.event_time - previous.event_time).total_seconds() / 3600
    speed = km / hours if hours > 0 else math.inf
    if speed > TRAVEL_MAX_KMH:
        return RuleHit("impossible_travel", f"{km:.0f} km in {hours * 60:.0f} min")
    return None


def amount_anomaly(event: TransactionEvent, past: Sequence[TransactionEvent]) -> RuleHit | None:
    """An amount far above what this account normally spends."""
    if len(past) < ANOMALY_MIN_HISTORY:
        return None
    typical = statistics.median(earlier.amount_minor for earlier in past)
    if event.amount_minor >= ANOMALY_MULTIPLE * typical:
        return RuleHit("amount_anomaly", f"{event.amount_minor / typical:.0f}x the usual amount")
    return None


Rule = Callable[[TransactionEvent, Sequence[TransactionEvent]], RuleHit | None]
RULES: list[Rule] = [velocity, impossible_travel, amount_anomaly]


def evaluate(event: TransactionEvent, history: Sequence[TransactionEvent]) -> list[RuleHit]:
    """Run every rule on one event. `history` may hold anything; only the usable part is kept.

    Rules see only this account's earlier events, oldest first. Events that arrive late
    (stamped after `event`) and the event itself are left out.
    """
    past = sorted(
        (
            earlier
            for earlier in history
            if earlier.account_id == event.account_id
            and earlier.event_time <= event.event_time
            and earlier.transaction_id != event.transaction_id
        ),
        key=lambda earlier: earlier.event_time,
    )
    return [hit for rule in RULES if (hit := rule(event, past)) is not None]