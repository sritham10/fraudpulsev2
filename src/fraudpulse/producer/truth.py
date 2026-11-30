"""Writes the held-back answer files. The pipeline never reads these; only evaluation does."""

import csv
from pathlib import Path

from fraudpulse.producer.generator import Dataset


def write_truth_files(dataset: Dataset, directory: Path) -> None:
    """Write fraud_labels.csv and merchant_truth.csv, one row per transaction."""
    directory.mkdir(parents=True, exist_ok=True)

    with (directory / "fraud_labels.csv").open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["transaction_id", "fraud_type"])
        for event in dataset.events:
            writer.writerow(
                [event.transaction_id, dataset.labels.get(event.transaction_id, "legit")]
            )

    with (directory / "merchant_truth.csv").open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["transaction_id", "merchant_descriptor", "clean_merchant"])
        for event in dataset.events:
            clean = dataset.merchants[event.transaction_id]
            writer.writerow([event.transaction_id, event.merchant_descriptor, clean])
