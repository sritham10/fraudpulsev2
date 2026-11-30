"""Synthetic transaction generator: normal behaviour only (fraud injection comes next).

Pure code with no Kafka in it. Sending to Kafka is a separate, thin layer, so this
can be tested without a broker running.
"""

import random
from dataclasses import dataclass
from datetime import datetime, timedelta
from uuid import UUID

from fraudpulse.schema import TransactionEvent

# Home cities for synthetic accounts: name -> (lat, lon).
CITIES: dict[str, tuple[float, float]] = {
    "Delhi": (28.6139, 77.2090),
    "Mumbai": (19.0760, 72.8777),
    "Bengaluru": (12.9716, 77.5946),
    "Hyderabad": (17.3850, 78.4867),
    "Chennai": (13.0827, 80.2707),
    "Kolkata": (22.5726, 88.3639),
}

# Clean merchant names. Messy raw variants come in task 13.
MERCHANTS: list[str] = [
    "Amazon",
    "Flipkart",
    "Swiggy",
    "Zomato",
    "BigBasket",
    "Uber",
    "Reliance Fresh",
    "Indian Oil",
    "Apollo Pharmacy",
    "IRCTC",
]

# How far a normal purchase strays from home, in degrees (roughly 5 km).
LOCAL_JITTER_DEG = 0.05


@dataclass(frozen=True)
class Account:
    account_id: str
    device_id: str
    home_city: str


def make_accounts(rng: random.Random, count: int) -> list[Account]:
    cities = list(CITIES)
    return [
        Account(account_id=f"acct_{i:05d}", device_id=f"dev_{i:05d}", home_city=rng.choice(cities))
        for i in range(count)
    ]


def _uuid(rng: random.Random) -> UUID:
    # Built from the seeded generator, so the same seed gives the same IDs.
    return UUID(int=rng.getrandbits(128), version=4)


def _amount_minor(rng: random.Random) -> int:
    # Most purchases are small and a few are large: log-normal, median about 500 INR.
    rupees = rng.lognormvariate(6.2, 0.9)
    return max(100, round(rupees * 100))


def normal_transaction(
    rng: random.Random, account: Account, event_time: datetime
) -> TransactionEvent:
    lat, lon = CITIES[account.home_city]
    return TransactionEvent(
        transaction_id=_uuid(rng),
        account_id=account.account_id,
        event_time=event_time,
        amount_minor=_amount_minor(rng),
        currency="INR",
        merchant_descriptor=rng.choice(MERCHANTS),
        country="IN",
        lat=lat + rng.uniform(-LOCAL_JITTER_DEG, LOCAL_JITTER_DEG),
        lon=lon + rng.uniform(-LOCAL_JITTER_DEG, LOCAL_JITTER_DEG),
        device_id=account.device_id,
    )


def generate_normal(
    seed: int, account_count: int, event_count: int, start: datetime, span: timedelta
) -> list[TransactionEvent]:
    """Normal transactions spread at random over [start, start + span), sorted by time."""
    rng = random.Random(seed)
    accounts = make_accounts(rng, account_count)
    seconds = int(span.total_seconds())
    events = []
    for _ in range(event_count):
        account = rng.choice(accounts)
        event_time = start + timedelta(seconds=rng.randrange(seconds))
        events.append(normal_transaction(rng, account, event_time))
    return sorted(events, key=lambda event: event.event_time)
