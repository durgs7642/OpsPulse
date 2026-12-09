from __future__ import annotations

import unittest
import uuid
from datetime import datetime, timedelta, timezone

from features import (
    FEATURE_COLUMNS,
    RollingFeatureWindow,
    most_deviant_metric,
    training_feature_rows,
)


def metric_event(
    time: datetime,
    *,
    service: str = "payment",
    cpu: float = 30,
    memory: float = 50,
) -> dict[str, str | float]:
    return {
        "eventId": str(uuid.uuid4()),
        "time": time.isoformat().replace("+00:00", "Z"),
        "service": service,
        "cpu": cpu,
        "memory": memory,
        "latencyMs": 120,
        "errorRate": 0.01,
    }


class RollingFeatureWindowTests(unittest.TestCase):
    def setUp(self) -> None:
        self.start = datetime(2026, 6, 1, tzinfo=timezone.utc)

    def test_features_use_the_trailing_sixty_seconds_and_population_std(self) -> None:
        window = RollingFeatureWindow()
        window.update(metric_event(self.start, cpu=10))
        window.update(metric_event(self.start + timedelta(seconds=30), cpu=14))
        features = window.update(
            metric_event(self.start + timedelta(seconds=90), cpu=20)
        )

        self.assertAlmostEqual(features["cpu_mean"], 17)
        self.assertAlmostEqual(features["cpu_std"], 3)
        self.assertAlmostEqual(features["cpu_rate"], 6 / 60)
        self.assertTrue(window.is_warmed)
        self.assertEqual(len(features), len(FEATURE_COLUMNS))

    def test_warmup_and_windows_are_independent_per_service(self) -> None:
        events = [
            metric_event(self.start + timedelta(seconds=index), service="auth")
            for index in range(62)
        ]
        events.extend(
            metric_event(
                self.start + timedelta(seconds=index),
                service="payment",
                cpu=90,
            )
            for index in range(62)
        )

        rows = training_feature_rows(events)
        self.assertEqual(len(rows), 4)

    def test_rejects_out_of_order_events_in_a_live_service_window(self) -> None:
        window = RollingFeatureWindow()
        window.update(metric_event(self.start + timedelta(seconds=2)))
        with self.assertRaisesRegex(ValueError, "time-ordered"):
            window.update(metric_event(self.start))

    def test_reports_the_metric_with_the_largest_scaled_feature_deviation(self) -> None:
        scaled = [0.0] * len(FEATURE_COLUMNS)
        scaled[FEATURE_COLUMNS.index("latencyMs_mean")] = 4
        self.assertEqual(most_deviant_metric(scaled), "latencyMs")


if __name__ == "__main__":
    unittest.main()
