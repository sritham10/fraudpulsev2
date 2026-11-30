"""Command line for the producer: generate transactions and send them to Kafka.

python -m fraudpulse.producer --events 10000 --seed 42
"""

import argparse
from collections import Counter
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path

from fraudpulse.producer.generator import generate_dataset
from fraudpulse.producer.kafka_publisher import make_producer, publish
from fraudpulse.producer.truth import write_truth_files


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Generate synthetic transactions and send them to Kafka."
    )
    parser.add_argument("--seed", type=int, default=42, help="same seed, same data")
    parser.add_argument("--accounts", type=int, default=200)
    parser.add_argument("--events", type=int, default=10_000, help="normal transactions")
    parser.add_argument("--days", type=int, default=7, help="length of the time window")
    parser.add_argument("--start", default="2026-12-01", help="first day, YYYY-MM-DD (UTC)")
    parser.add_argument("--attacks-per-type", type=int, default=20)
    parser.add_argument("--trips", type=int, default=10, help="real multi-day trips (not fraud)")
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--topic", default="transactions")
    parser.add_argument("--truth-dir", type=Path, default=Path("data"), help="held-back answers")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> None:
    args = parse_args(argv)
    dataset = generate_dataset(
        seed=args.seed,
        account_count=args.accounts,
        event_count=args.events,
        start=datetime.fromisoformat(args.start).replace(tzinfo=UTC),
        span=timedelta(days=args.days),
        attacks_per_type=args.attacks_per_type,
        trips=args.trips,
    )
    # Truth goes to files only. It never goes into Kafka.
    write_truth_files(dataset, args.truth_dir)
    delivered = publish(make_producer(args.bootstrap), args.topic, dataset.events)

    print(f"Sent {delivered} events to topic '{args.topic}' at {args.bootstrap}")
    print(f"Fraud injected: {dict(Counter(dataset.labels.values()))}")
    print(f"Answer files written to {args.truth_dir}/ (the pipeline must never read these)")
