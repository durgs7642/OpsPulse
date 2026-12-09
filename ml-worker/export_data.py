from __future__ import annotations

import argparse
import csv
import json
import logging
import os
import time
import uuid
from pathlib import Path
from typing import Any

from kafka import KafkaConsumer

from config import PROJECT_ROOT, kafka_bootstrap_servers
from features import METRIC_EVENT_COLUMNS, normalize_metric_event

LOGGER = logging.getLogger("opspulse.training-export")
DEFAULT_OUTPUT = Path(__file__).resolve().parent / "data" / "clean_metrics.csv"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Export clean metrics from Kafka to a training CSV."
    )
    parser.add_argument(
        "--duration-minutes",
        type=int,
        default=60,
        help="Capture duration from 60 to 120 minutes (default: 60).",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=DEFAULT_OUTPUT,
        help="Destination CSV path.",
    )
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="Replace an existing output CSV after a successful capture.",
    )
    args = parser.parse_args()
    if not 60 <= args.duration_minutes <= 120:
        parser.error("--duration-minutes must be between 60 and 120.")
    return args


def _decode_metric(value: bytes | None) -> dict[str, Any]:
    if value is None:
        raise ValueError("Kafka metrics record has no value.")
    try:
        payload = json.loads(value.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError("Kafka metrics record is not valid UTF-8 JSON.") from error
    return normalize_metric_event(payload)


def export_clean_metrics(
    output: Path,
    duration_minutes: int,
    overwrite: bool = False,
) -> int:
    if not 60 <= duration_minutes <= 120:
        raise ValueError("Export duration must be between 60 and 120 minutes.")
    if output.exists() and not overwrite:
        raise FileExistsError(
            f"{output} already exists; choose another path or pass --overwrite."
        )

    output.parent.mkdir(parents=True, exist_ok=True)
    partial_path = output.with_suffix(output.suffix + ".partial")
    consumer = KafkaConsumer(
        "metrics",
        bootstrap_servers=kafka_bootstrap_servers(),
        group_id=f"opspulse-training-export-{uuid.uuid4()}",
        auto_offset_reset="latest",
        enable_auto_commit=False,
        consumer_timeout_ms=1_000,
    )
    record_count = 0
    deadline = time.monotonic() + duration_minutes * 60
    try:
        with partial_path.open("w", newline="", encoding="utf-8") as output_file:
            writer = csv.DictWriter(output_file, fieldnames=METRIC_EVENT_COLUMNS)
            writer.writeheader()
            next_progress_log = time.monotonic() + 60

            while time.monotonic() < deadline:
                remaining_ms = max(
                    1,
                    min(1_000, int((deadline - time.monotonic()) * 1_000)),
                )
                records = consumer.poll(timeout_ms=remaining_ms, max_records=1_000)
                for topic_records in records.values():
                    for record in topic_records:
                        try:
                            event = _decode_metric(record.value)
                        except (TypeError, ValueError) as error:
                            LOGGER.warning(
                                "Skipping invalid metrics record partition=%s offset=%s: %s",
                                record.partition,
                                record.offset,
                                error,
                            )
                            continue
                        writer.writerow(event)
                        record_count += 1

                if record_count and record_count % 100 == 0:
                    output_file.flush()
                if time.monotonic() >= next_progress_log:
                    LOGGER.info("Exported %d clean metric events.", record_count)
                    next_progress_log = time.monotonic() + 60

        if record_count == 0:
            raise RuntimeError(
                "No valid metrics were received; confirm the no-faults simulator is publishing."
            )
        os.replace(partial_path, output)
        return record_count
    finally:
        try:
            consumer.close()
        finally:
            if partial_path.exists():
                partial_path.unlink()


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    args = parse_args()
    output = args.output
    if not output.is_absolute():
        output = PROJECT_ROOT / output
    count = export_clean_metrics(
        output=output,
        duration_minutes=args.duration_minutes,
        overwrite=args.overwrite,
    )
    LOGGER.info(
        "Exported %d clean metric events to %s over %d minutes.",
        count,
        output,
        args.duration_minutes,
    )


if __name__ == "__main__":
    main()
