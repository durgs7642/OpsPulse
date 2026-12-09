from __future__ import annotations

import argparse
import csv
import json
import math
import sys
import uuid
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import TextIO

DETECTORS = ("zscore", "iforest")
SERVICES = ("auth", "payment", "order", "inventory")


@dataclass(frozen=True)
class FaultWindow:
    fault_id: str
    service: str
    fault_type: str
    start: datetime
    end: datetime


@dataclass(frozen=True)
class Anomaly:
    anomaly_id: str
    detector: str
    service: str
    observed_at: datetime
    detected_at: datetime


@dataclass(frozen=True)
class Evaluation:
    precision: float
    recall: float
    f1: float
    false_alerts: int
    mean_detection_delay_seconds: float | None
    total_faults: int
    detected_faults: int


def parse_timestamp(value: object, field: str) -> datetime:
    if not isinstance(value, str) or not value:
        raise ValueError(f"{field} must be a non-empty ISO-8601 timestamp.")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise ValueError(f"{field} must be a valid ISO-8601 timestamp.") from error
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError(f"{field} must include a timezone.")
    return parsed.astimezone(timezone.utc)


def _required_text(row: Mapping[str, object], field: str) -> str:
    value = row.get(field)
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field} must be a non-empty string.")
    return value.strip()


def _uuid_text(row: Mapping[str, object], field: str) -> str:
    value = _required_text(row, field)
    try:
        return str(uuid.UUID(value))
    except ValueError as error:
        raise ValueError(f"{field} must be a UUID.") from error


def _service(row: Mapping[str, object]) -> str:
    service = _required_text(row, "service")
    if service not in SERVICES:
        raise ValueError(f"service must be one of {', '.join(SERVICES)}.")
    return service


def load_ground_truth(path: Path) -> list[FaultWindow]:
    required_columns = {
        "ground_truth_id",
        "service",
        "fault_type",
        "start_time",
        "end_time",
    }
    faults: list[FaultWindow] = []
    seen_ids: set[str] = set()
    with path.open(newline="", encoding="utf-8-sig") as csv_file:
        reader = csv.DictReader(csv_file)
        missing_columns = required_columns.difference(reader.fieldnames or [])
        if missing_columns:
            raise ValueError(
                f"Ground-truth CSV is missing columns: {', '.join(sorted(missing_columns))}."
            )
        for line_number, row in enumerate(reader, start=2):
            try:
                fault_id = _uuid_text(row, "ground_truth_id")
                service = _service(row)
                fault_type = _required_text(row, "fault_type")
                start = parse_timestamp(row.get("start_time"), "start_time")
                end = parse_timestamp(row.get("end_time"), "end_time")
                if end < start:
                    raise ValueError("end_time must be at or after start_time.")
                if fault_id in seen_ids:
                    raise ValueError(f"Duplicate ground_truth_id {fault_id}.")
            except ValueError as error:
                raise ValueError(f"Invalid ground-truth CSV line {line_number}: {error}") from error
            seen_ids.add(fault_id)
            faults.append(FaultWindow(fault_id, service, fault_type, start, end))
    return faults


def _normalize_anomaly(payload: object, line_number: int) -> Anomaly:
    if not isinstance(payload, Mapping):
        raise ValueError(f"Anomaly JSONL line {line_number} must be a JSON object.")
    try:
        anomaly_id = _uuid_text(payload, "anomalyId")
        detector = _required_text(payload, "detector")
        if detector not in DETECTORS:
            raise ValueError(f"detector must be one of {', '.join(DETECTORS)}.")
        observed_at = parse_timestamp(payload.get("observedAt"), "observedAt")
        detected_at = parse_timestamp(payload.get("detectedAt"), "detectedAt")
        return Anomaly(
            anomaly_id,
            detector,
            _service(payload),
            observed_at,
            detected_at,
        )
    except ValueError as error:
        raise ValueError(f"Invalid anomaly JSONL line {line_number}: {error}") from error


def load_anomalies(path: Path) -> list[Anomaly]:
    anomalies: list[Anomaly] = []
    seen: dict[str, Anomaly] = {}
    with path.open(encoding="utf-8-sig") as jsonl_file:
        for line_number, line in enumerate(jsonl_file, start=1):
            if not line.strip():
                continue
            try:
                payload = json.loads(line)
            except json.JSONDecodeError as error:
                raise ValueError(
                    f"Invalid anomaly JSONL line {line_number}: malformed JSON."
                ) from error
            anomaly = _normalize_anomaly(payload, line_number)
            previous = seen.get(anomaly.anomaly_id)
            if previous is not None:
                if previous != anomaly:
                    raise ValueError(
                        f"Anomaly ID {anomaly.anomaly_id} has conflicting records."
                    )
                continue
            seen[anomaly.anomaly_id] = anomaly
            anomalies.append(anomaly)
    return anomalies


def _affects_fault_service(fault: FaultWindow, anomaly_service: str) -> bool:
    if fault.service == anomaly_service:
        return True
    return (
        fault.fault_type == "cascading_failure"
        and fault.service == "payment"
        and anomaly_service == "order"
    )


def evaluate(
    ground_truth: Iterable[FaultWindow],
    anomalies: Iterable[Anomaly],
    start: datetime,
    end: datetime,
) -> dict[str, Evaluation]:
    if start.tzinfo is None or start.utcoffset() is None:
        raise ValueError("Evaluation start must include a timezone.")
    if end.tzinfo is None or end.utcoffset() is None:
        raise ValueError("Evaluation end must include a timezone.")
    start = start.astimezone(timezone.utc)
    end = end.astimezone(timezone.utc)
    if end <= start:
        raise ValueError("Evaluation end must be later than evaluation start.")

    faults = [
        fault
        for fault in ground_truth
        if start <= fault.start < end
    ]
    in_range_anomalies = [
        anomaly
        for anomaly in anomalies
        if start <= anomaly.observed_at < end
    ]
    results: dict[str, Evaluation] = {}

    for detector in DETECTORS:
        first_detection_by_fault: dict[str, datetime] = {}
        false_alerts = 0
        for anomaly in in_range_anomalies:
            if anomaly.detector != detector:
                continue
            matching_faults = [
                fault
                for fault in faults
                if fault.start <= anomaly.observed_at < fault.end
                and _affects_fault_service(fault, anomaly.service)
            ]
            if not matching_faults:
                false_alerts += 1
                continue
            for fault in matching_faults:
                first_detection = first_detection_by_fault.get(fault.fault_id)
                if first_detection is None or anomaly.detected_at < first_detection:
                    first_detection_by_fault[fault.fault_id] = anomaly.detected_at

        total_faults = len(faults)
        detected_faults = len(first_detection_by_fault)
        precision_denominator = detected_faults + false_alerts
        precision = (
            detected_faults / precision_denominator
            if precision_denominator
            else 0.0
        )
        recall = detected_faults / total_faults if total_faults else 0.0
        f1 = (
            2 * precision * recall / (precision + recall)
            if precision + recall
            else 0.0
        )
        delays = [
            (first_detection_by_fault[fault.fault_id] - fault.start).total_seconds()
            for fault in faults
            if fault.fault_id in first_detection_by_fault
        ]
        results[detector] = Evaluation(
            precision=precision,
            recall=recall,
            f1=f1,
            false_alerts=false_alerts,
            mean_detection_delay_seconds=(
                math.fsum(delays) / len(delays) if delays else None
            ),
            total_faults=total_faults,
            detected_faults=detected_faults,
        )
    return results


def render_markdown(results: Mapping[str, Evaluation]) -> str:
    lines = [
        "| Detector | Precision | Recall | F1 | False alerts | Mean detection delay (s) |",
        "| --- | ---: | ---: | ---: | ---: | ---: |",
    ]
    for detector in DETECTORS:
        result = results[detector]
        delay = (
            "n/a"
            if result.mean_detection_delay_seconds is None
            else f"{result.mean_detection_delay_seconds:.3f}"
        )
        lines.append(
            f"| {detector} | {result.precision:.3f} | {result.recall:.3f} "
            f"| {result.f1:.3f} | {result.false_alerts} | {delay} |"
        )
    return "\n".join(lines)


def main(argv: Sequence[str] | None = None, output: TextIO = sys.stdout) -> int:
    parser = argparse.ArgumentParser(
        description="Compare z-score and Isolation Forest anomalies with ground-truth fault windows."
    )
    parser.add_argument(
        "--ground-truth",
        required=True,
        type=Path,
        help="Ground-truth CSV exported from TimescaleDB.",
    )
    parser.add_argument(
        "--anomalies",
        required=True,
        type=Path,
        help="JSONL records exported from the anomalies Kafka topic.",
    )
    parser.add_argument(
        "--start-time",
        required=True,
        help="Inclusive UTC evaluation start (ISO-8601).",
    )
    parser.add_argument(
        "--end-time",
        required=True,
        help="Exclusive UTC evaluation end (ISO-8601).",
    )
    parser.add_argument("--output", type=Path, help="Optional path to save the Markdown table.")
    args = parser.parse_args(argv)
    try:
        results = evaluate(
            load_ground_truth(args.ground_truth),
            load_anomalies(args.anomalies),
            parse_timestamp(args.start_time, "--start-time"),
            parse_timestamp(args.end_time, "--end-time"),
        )
        table = render_markdown(results)
        if args.output is not None:
            args.output.parent.mkdir(parents=True, exist_ok=True)
            args.output.write_text(table + "\n", encoding="utf-8")
    except (OSError, ValueError) as error:
        parser.error(str(error))
    print(table, file=output)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
