from __future__ import annotations

import math
import uuid
from collections import deque
from collections.abc import Iterable, Mapping, Sequence
from datetime import datetime, timedelta, timezone
from typing import Any

SERVICE_NAMES = ("auth", "payment", "order", "inventory")
METRIC_NAMES = ("cpu", "memory", "latencyMs", "errorRate")
FEATURE_STAT_NAMES = ("mean", "std", "rate")
FEATURE_COLUMNS = tuple(
    f"{metric}_{stat}"
    for metric in METRIC_NAMES
    for stat in FEATURE_STAT_NAMES
)
FEATURE_GROUPS = {
    metric: tuple(f"{metric}_{stat}" for stat in FEATURE_STAT_NAMES)
    for metric in METRIC_NAMES
}
METRIC_EVENT_COLUMNS = (
    "eventId",
    "time",
    "service",
    *METRIC_NAMES,
)
WINDOW_SECONDS = 60
WINDOW_DURATION = timedelta(seconds=WINDOW_SECONDS)

MetricEvent = dict[str, str | float]
FeatureRow = dict[str, float]


def parse_event_time(value: object) -> datetime:
    if not isinstance(value, str) or not value:
        raise ValueError("Metric event time must be an ISO-8601 string.")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise ValueError("Metric event time must be a valid ISO-8601 timestamp.") from error
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("Metric event time must include a timezone.")
    return parsed.astimezone(timezone.utc)


def normalize_metric_event(payload: object) -> MetricEvent:
    if not isinstance(payload, Mapping):
        raise ValueError("Metric event must be a JSON object.")

    event_id = payload.get("eventId")
    if not isinstance(event_id, str):
        raise ValueError("Metric event eventId must be a UUID string.")
    try:
        normalized_event_id = str(uuid.UUID(event_id))
    except ValueError as error:
        raise ValueError("Metric event eventId must be a UUID string.") from error

    event_time = payload.get("time")
    if not isinstance(event_time, str):
        raise ValueError("Metric event time must be an ISO-8601 string.")
    parsed_time = parse_event_time(event_time)
    service = payload.get("service")
    if not isinstance(service, str) or service not in SERVICE_NAMES:
        raise ValueError(f"Metric event service must be one of {SERVICE_NAMES}.")

    normalized: MetricEvent = {
        "eventId": normalized_event_id,
        "time": event_time,
        "service": service,
    }
    for metric in METRIC_NAMES:
        value = payload.get(metric)
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(f"Metric event {metric} must be a finite number.")
        numeric_value = float(value)
        if not math.isfinite(numeric_value):
            raise ValueError(f"Metric event {metric} must be a finite number.")
        if metric in ("cpu", "memory") and not 0 <= numeric_value <= 100:
            raise ValueError(f"Metric event {metric} must be between 0 and 100.")
        if metric == "errorRate" and not 0 <= numeric_value <= 1:
            raise ValueError("Metric event errorRate must be between 0 and 1.")
        if metric == "latencyMs" and numeric_value < 0:
            raise ValueError("Metric event latencyMs must be non-negative.")
        normalized[metric] = numeric_value

    if not math.isfinite(parsed_time.timestamp()):
        raise ValueError("Metric event time is outside the supported range.")
    return normalized


def metric_event_from_csv(row: Mapping[str, str]) -> MetricEvent:
    payload: dict[str, Any] = {
        "eventId": row.get("eventId"),
        "time": row.get("time"),
        "service": row.get("service"),
    }
    for metric in METRIC_NAMES:
        raw_value = row.get(metric)
        try:
            payload[metric] = float(raw_value) if raw_value is not None else None
        except ValueError as error:
            raise ValueError(f"CSV metric {metric} must be numeric.") from error
    return normalize_metric_event(payload)


class RollingFeatureWindow:
    def __init__(self) -> None:
        self._events: deque[tuple[datetime, MetricEvent]] = deque()
        self._service: str | None = None
        self._last_event_time: datetime | None = None
        self.is_warmed = False

    def update(self, payload: object) -> FeatureRow:
        event = normalize_metric_event(payload)
        event_time = parse_event_time(event["time"])
        service = event["service"]
        if self._service is not None and service != self._service:
            raise ValueError("A rolling feature window can contain only one service.")
        if (
            self._last_event_time is not None
            and event_time < self._last_event_time
        ):
            raise ValueError("Metric events in a service window must be time-ordered.")

        self._service = service
        self._last_event_time = event_time
        cutoff = event_time - WINDOW_DURATION
        while self._events and self._events[0][0] < cutoff:
            self._events.popleft()
        self._events.append((event_time, event))
        self.is_warmed = (
            event_time - self._events[0][0] >= WINDOW_DURATION
        )

        features: FeatureRow = {}
        first_time = self._events[0][0]
        elapsed_seconds = (event_time - first_time).total_seconds()
        for metric in METRIC_NAMES:
            values = [sample[metric] for _, sample in self._events]
            mean = math.fsum(values) / len(values)
            variance = math.fsum((value - mean) ** 2 for value in values) / len(
                values
            )
            rate = (
                0.0
                if elapsed_seconds == 0
                else (values[-1] - values[0]) / elapsed_seconds
            )
            features[f"{metric}_mean"] = mean
            features[f"{metric}_std"] = math.sqrt(variance)
            features[f"{metric}_rate"] = rate
        return features


def feature_vector(features: Mapping[str, float]) -> list[float]:
    try:
        values = [float(features[column]) for column in FEATURE_COLUMNS]
    except (KeyError, TypeError, ValueError) as error:
        raise ValueError("Feature row does not match the expected columns.") from error
    if any(not math.isfinite(value) for value in values):
        raise ValueError("Feature values must all be finite.")
    return values


def training_feature_rows(
    events: Iterable[Mapping[str, object]],
) -> list[FeatureRow]:
    normalized_events = [normalize_metric_event(event) for event in events]
    normalized_events.sort(
        key=lambda event: (
            str(event["service"]),
            parse_event_time(event["time"]),
        )
    )

    windows: dict[str, RollingFeatureWindow] = {}
    feature_rows: list[FeatureRow] = []
    for event in normalized_events:
        service = str(event["service"])
        window = windows.get(service)
        if window is None:
            window = RollingFeatureWindow()
            windows[service] = window
        features = window.update(event)
        if window.is_warmed:
            feature_rows.append(features)
    return feature_rows


def most_deviant_metric(scaled_features: Sequence[float]) -> str:
    if len(scaled_features) != len(FEATURE_COLUMNS):
        raise ValueError("Scaled feature vector has an unexpected length.")
    scores = {
        metric: math.sqrt(
            math.fsum(
                float(scaled_features[FEATURE_COLUMNS.index(column)]) ** 2
                for column in FEATURE_GROUPS[metric]
            )
            / len(FEATURE_GROUPS[metric])
        )
        for metric in METRIC_NAMES
    }
    if any(not math.isfinite(score) for score in scores.values()):
        raise ValueError("Scaled feature values must all be finite.")
    return max(scores, key=scores.__getitem__)
