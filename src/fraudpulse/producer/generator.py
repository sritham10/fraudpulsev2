"""Synthetic transaction generator: normal behaviour, injected fraud, real trips, messy names.

Pure code with no Kafka in it. Sending to Kafka is a separate, thin layer, so this
can be tested without a broker running.
"""

import random
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import NamedTuple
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

# Clean merchant name -> the ways its name shows up on a card statement.
# No alias may belong to two merchants, or the answer key would be ambiguous.
MERCHANT_ALIASES: dict[str, list[str]] = {
    "Amazon": ["AMAZON", "AMZN", "AMAZON PAY", "AMZN MKTP IN"],
    "Flipkart": ["FLIPKART", "FLPKRT", "FLIPKART INTRNET", "FK MARKETPLACE"],
    "Swiggy": ["SWIGGY", "SWIGGY ORDER", "BUNDL TECH", "SWGY"],
    "Zomato": ["ZOMATO", "ZOMATO ONLINE", "ZMT FOOD", "ZOMATO LTD"],
    "BigBasket": ["BIGBASKET", "BIGBSKT", "BB DAILY", "BB SUPERMARKET"],
    "Uber": ["UBER", "UBER INDIA", "UBER TRIP", "UBR"],
    "Reliance Fresh": ["RELIANCE FRESH", "RIL FRESH", "RELIANCE RETAIL", "RELNCE FRSH"],
    "Indian Oil": ["INDIAN OIL", "IOCL", "INDIANOIL FUEL", "IOC PETROL PUMP"],
    "Apollo Pharmacy": ["APOLLO PHARMACY", "APOLLO PHARM", "APOLLO 24 7", "APOLLO PHRMCY"],
    "IRCTC": ["IRCTC", "IRCTC TICKETS", "IRCTC E TKT", "IRCTC RAIL"],
}
MERCHANTS: list[str] = list(MERCHANT_ALIASES)

# Payment gateways often glue their name in front of the merchant's.
GATEWAY_PREFIXES: list[str] = ["PAYU*", "RZP*", "PTM*", "CCAV*", "BILLDESK*"]

# Card statements cut descriptors at a fixed width.
DESCRIPTOR_MAX_LEN = 25

# How far a normal purchase strays from home, in degrees (roughly 5 km).
LOCAL_JITTER_DEG = 0.05


class Built(NamedTuple):
    """A generated event plus its clean merchant name.

    The clean name is held-back truth. It is never part of the event.
    """

    event: TransactionEvent
    merchant: str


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


def messy_descriptor(rng: random.Random, merchant: str) -> str:
    """The merchant's name as a card statement might print it: abbreviated, prefixed, cut off."""
    text = rng.choice(MERCHANT_ALIASES[merchant])
    if rng.random() < 0.4:
        text = rng.choice(GATEWAY_PREFIXES) + text
    roll = rng.random()
    if roll < 0.3:
        text += f" {rng.randint(1000, 99999)}"
    elif roll < 0.5:
        text += rng.choice([" IN", " ONLINE", " POS"])
    if rng.random() < 0.15:
        text = text.replace(" ", "  ", 1)
    if rng.random() < 0.1:
        text = text.title()
    return text[:DESCRIPTOR_MAX_LEN].rstrip()


def make_transaction(
    rng: random.Random,
    account: Account,
    event_time: datetime,
    city: str | None = None,
    amount_minor: int | None = None,
) -> Built:
    """One purchase near `city` (default: the account's home city)."""
    lat, lon = CITIES[city or account.home_city]
    merchant = rng.choice(MERCHANTS)
    event = TransactionEvent(
        transaction_id=_uuid(rng),
        account_id=account.account_id,
        event_time=event_time,
        amount_minor=amount_minor if amount_minor is not None else _amount_minor(rng),
        currency="INR",
        merchant_descriptor=messy_descriptor(rng, merchant),
        country="IN",
        lat=lat + rng.uniform(-LOCAL_JITTER_DEG, LOCAL_JITTER_DEG),
        lon=lon + rng.uniform(-LOCAL_JITTER_DEG, LOCAL_JITTER_DEG),
        device_id=account.device_id,
    )
    return Built(event, merchant)


def _random_time(
    rng: random.Random, start: datetime, span: timedelta, margin: timedelta
) -> datetime:
    """A random moment in [start, start + span - margin), so a pattern fits in the window."""
    room = int((span - margin).total_seconds())
    if room <= 0:
        raise ValueError("time window is too short for this pattern")
    return start + timedelta(seconds=rng.randrange(room))


def _normal_events(
    rng: random.Random, accounts: list[Account], count: int, start: datetime, span: timedelta
) -> list[Built]:
    built = []
    for _ in range(count):
        account = rng.choice(accounts)
        event_time = _random_time(rng, start, span, margin=timedelta(0))
        built.append(make_transaction(rng, account, event_time))
    return built


def generate_normal(
    seed: int, account_count: int, event_count: int, start: datetime, span: timedelta
) -> list[TransactionEvent]:
    """Normal transactions spread at random over [start, start + span), sorted by time."""
    rng = random.Random(seed)
    accounts = make_accounts(rng, account_count)
    built = _normal_events(rng, accounts, event_count, start, span)
    return sorted((b.event for b in built), key=lambda event: event.event_time)


# --- Fraud patterns, one per rule in the rule engine ---------------------------------

VELOCITY_BURST_SIZE = 6
VELOCITY_GAP_SECONDS = (5, 20)
TRAVEL_DELAY_MINUTES = (10, 30)
ANOMALY_RUPEES = (50_000, 200_000)
TRIP_DAYS = (2, 4)
TRIP_QUIET_HOURS = 12


@dataclass(frozen=True)
class Dataset:
    """Events for the pipeline, plus the held-back truth.

    `labels` maps a transaction ID to its fraud type. Anything not in it is legitimate.
    `merchants` maps every transaction ID to its clean merchant name.
    Neither travels inside the events: the pipeline must not see the answers.
    """

    events: list[TransactionEvent]
    labels: dict[UUID, str]
    merchants: dict[UUID, str]


def _velocity_burst(
    rng: random.Random, account: Account, start: datetime, span: timedelta
) -> list[Built]:
    """A stolen card tested quickly: several purchases seconds apart. All are fraud."""
    t = _random_time(rng, start, span, margin=timedelta(hours=1))
    burst = []
    for _ in range(VELOCITY_BURST_SIZE):
        t += timedelta(seconds=rng.randint(*VELOCITY_GAP_SECONDS))
        burst.append(make_transaction(rng, account, t))
    return burst


def _impossible_travel(
    rng: random.Random, account: Account, start: datetime, span: timedelta
) -> tuple[Built, Built]:
    """A genuine purchase at home, then one in another city minutes later.

    Only the second one is fraud: nobody gets from Delhi to Chennai in 20 minutes.
    """
    t = _random_time(rng, start, span, margin=timedelta(hours=1))
    genuine = make_transaction(rng, account, t)
    far_city = rng.choice([c for c in CITIES if c != account.home_city])
    later = t + timedelta(minutes=rng.randint(*TRAVEL_DELAY_MINUTES))
    return genuine, make_transaction(rng, account, later, city=far_city)


def _amount_anomaly(
    rng: random.Random, account: Account, start: datetime, span: timedelta
) -> Built:
    """One purchase far above anything this account normally spends. Fraud."""
    t = _random_time(rng, start, span, margin=timedelta(0))
    return make_transaction(rng, account, t, amount_minor=rng.randint(*ANOMALY_RUPEES) * 100)


def _add_trip(
    rng: random.Random,
    account: Account,
    built: list[Built],
    start: datetime,
    span: timedelta,
) -> list[Built]:
    """A real multi-day trip to another city. NOT fraud.

    The account is quiet for 12 hours before and after (the flight), so legitimate data
    never looks like impossible travel. The rule engine must not flag these.
    """
    quiet = timedelta(hours=TRIP_QUIET_HOURS)
    length = timedelta(days=rng.randint(*TRIP_DAYS))
    depart = _random_time(rng, start + quiet, span - 2 * quiet, margin=length)
    back = depart + length
    city = rng.choice([c for c in CITIES if c != account.home_city])
    blackout_start, blackout_end = depart - quiet, back + quiet
    kept = [
        b
        for b in built
        if b.event.account_id != account.account_id
        or not blackout_start <= b.event.event_time <= blackout_end
    ]
    hours = sorted(rng.sample(range(int(length.total_seconds() // 3600)), k=4))
    trip = [make_transaction(rng, account, depart + timedelta(hours=h), city=city) for h in hours]
    return kept + trip


def generate_dataset(
    seed: int,
    account_count: int,
    event_count: int,
    start: datetime,
    span: timedelta,
    attacks_per_type: int = 5,
    trips: int = 5,
) -> Dataset:
    """Normal traffic, real trips, and injected fraud, with the answers kept separately."""
    if account_count - trips < attacks_per_type:
        raise ValueError("not enough accounts for the trips and attacks requested")
    # A trip needs quiet time on both sides plus its own length, so the window must be longer.
    shortest = 2 * timedelta(hours=TRIP_QUIET_HOURS) + timedelta(days=TRIP_DAYS[1])
    if trips and span <= shortest:
        raise ValueError(f"with trips, span must be longer than {shortest}; got {span}")
    rng = random.Random(seed)
    accounts = make_accounts(rng, account_count)
    built = _normal_events(rng, accounts, event_count, start, span)
    labels: dict[UUID, str] = {}

    # Travellers and victims are different accounts, so a trip never overlaps an attack.
    shuffled = accounts[:]
    rng.shuffle(shuffled)
    travellers, others = shuffled[:trips], shuffled[trips:]

    for account in travellers:
        built = _add_trip(rng, account, built, start, span)

    for account in rng.sample(others, attacks_per_type):
        for item in _velocity_burst(rng, account, start, span):
            built.append(item)
            labels[item.event.transaction_id] = "velocity"

    for account in rng.sample(others, attacks_per_type):
        genuine, fraud = _impossible_travel(rng, account, start, span)
        built += [genuine, fraud]
        labels[fraud.event.transaction_id] = "impossible_travel"

    for account in rng.sample(others, attacks_per_type):
        fraud = _amount_anomaly(rng, account, start, span)
        built.append(fraud)
        labels[fraud.event.transaction_id] = "amount_anomaly"

    ordered = sorted(built, key=lambda b: b.event.event_time)
    return Dataset(
        events=[b.event for b in ordered],
        labels=labels,
        merchants={b.event.transaction_id: b.merchant for b in ordered},
    )
