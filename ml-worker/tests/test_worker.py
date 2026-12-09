from __future__ import annotations

import unittest

import numpy as np
from sklearn.ensemble import IsolationForest
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

from features import FEATURE_COLUMNS
from worker import create_anomaly_event


class WorkerTests(unittest.TestCase):
    def setUp(self) -> None:
        random = np.random.default_rng(42)
        training_matrix = random.normal(size=(200, len(FEATURE_COLUMNS)))
        self.model = Pipeline(
            [
                ("scaler", StandardScaler()),
                (
                    "isolation_forest",
                    IsolationForest(
                        contamination=0.05,
                        n_estimators=50,
                        random_state=42,
                    ),
                ),
            ]
        )
        self.model.fit(training_matrix)
        self.event = {
            "eventId": "f741720f-f5a4-4a51-bf9e-4e289c1dba97",
            "time": "2026-06-01T06:01:00Z",
            "service": "payment",
            "cpu": 95.0,
            "memory": 50.0,
            "latencyMs": 120.0,
            "errorRate": 0.01,
        }
        self.features = dict.fromkeys(FEATURE_COLUMNS, 0.0)
        self.features["cpu_mean"] = 20.0

    def test_publishes_iforest_event_with_most_deviant_metric(self) -> None:
        anomaly = create_anomaly_event(
            self.event,
            self.features,
            self.model,
            threshold=1.0,
        )

        self.assertIsNotNone(anomaly)
        self.assertEqual(anomaly["detector"], "iforest")
        self.assertEqual(anomaly["metric"], "cpu")
        self.assertEqual(anomaly["value"], 95.0)
        self.assertGreater(anomaly["score"], 0)
        self.assertEqual(anomaly["observedAt"], self.event["time"])

    def test_returns_no_event_for_a_score_above_the_anomaly_threshold(self) -> None:
        anomaly = create_anomaly_event(
            self.event,
            self.features,
            self.model,
            threshold=-10.0,
        )

        self.assertIsNone(anomaly)


if __name__ == "__main__":
    unittest.main()
