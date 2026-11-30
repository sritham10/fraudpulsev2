import csv
from collections import Counter, defaultdict
from datetime import UTC, datetime, timedelta

from fraudpulse.producer.generator import (
    DESCRIPTOR_MAX_LEN,
    GATEWAY_PREFIXES,
    MERCHANT_ALIASES,
    MERCHANTS,
    generate_dataset,
)
from fraudpulse.producer.truth import write_truth_files

START = datetime(2026, 12, 1, tzinfo=UTC)


def dataset(seed: int = 7):
    return generate_dataset(
        seed=seed,
        account_count=50,
        event_count=2000,
        start=START,
        span=timedelta(days=7),
        attacks_per_type=5,
        trips=5,
    )


def test_no_alias_belongs_to_two_merchants():
    aliases = [alias for names in MERCHANT_ALIASES.values() for alias in names]

    assert len(aliases) == len(set(aliases))


def test_longest_prefix_plus_longest_alias_still_fits():
    # If this fails, truncation could cut the merchant's own name off.
    longest_alias = max(len(a) for names in MERCHANT_ALIASES.values() for a in names)
    longest_prefix = max(len(p) for p in GATEWAY_PREFIXES)

    assert longest_prefix + longest_alias <= DESCRIPTOR_MAX_LEN


def test_every_event_has_a_known_clean_merchant():
    data = dataset()

    assert set(data.merchants) == {e.transaction_id for e in data.events}
    assert set(data.merchants.values()) <= set(MERCHANTS)


def test_descriptors_fit_the_statement_width():
    assert all(len(e.merchant_descriptor) <= DESCRIPTOR_MAX_LEN for e in dataset().events)


def test_each_merchant_shows_up_under_many_spellings():
    data = dataset()
    spellings = defaultdict(set)
    for e in data.events:
        spellings[data.merchants[e.transaction_id]].add(e.merchant_descriptor)

    assert set(spellings) == set(MERCHANTS)
    assert all(len(variants) >= 5 for variants in spellings.values())


def test_most_descriptors_are_not_just_the_clean_name():
    data = dataset()
    plain = sum(
        e.merchant_descriptor.upper() == data.merchants[e.transaction_id].upper()
        for e in data.events
    )

    assert plain / len(data.events) < 0.3


def test_truth_files_have_one_row_per_transaction(tmp_path):
    data = dataset()

    write_truth_files(data, tmp_path)

    with (tmp_path / "fraud_labels.csv").open() as f:
        labels = list(csv.DictReader(f))
    with (tmp_path / "merchant_truth.csv").open() as f:
        merchants = list(csv.DictReader(f))
    assert len(labels) == len(merchants) == len(data.events)
    assert Counter(row["fraud_type"] for row in labels) == {
        "legit": len(data.events) - len(data.labels),
        **Counter(data.labels.values()),
    }
