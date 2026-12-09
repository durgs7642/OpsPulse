from __future__ import annotations

import csv
import json
import tempfile
import unittest
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

from train import train_model
from worker import load_artifacts


class TrainingTests(unittest.TestCase):
    def test_saves_model_and_threshold_metadata_next_to_each_other(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_directory:
            directory = Path(temporary_directory)
            data_path = directory / "clean.csv"
            model_path = directory / "isolation-forest.joblib"
            start = datetime(2026, 6, 1, tzinfo=timezone.utc)
            fields = [
                "eventId",
                "time",
                "service",
                "cpu",
                "memory",
                "latencyMs",
                "errorRate",
            ]
            with data_path.open("w", newline="", encoding="utf-8") as csv_file:
                writer = csv.DictWriter(csv_file, fieldnames=fields)
                writer.writeheader()
                for index in range(90):
                    writer.writerow(
                        {
                            "eventId": str(uuid.uuid4()),
                            "time": (
                                start + timedelta(seconds=index)
                            ).isoformat().replace("+00:00", "Z"),
                            "service": "payment",
                            "cpu": 30 + (index % 7) * 0.1,
                            "memory": 50 + (index % 5) * 0.1,
                            "latencyMs": 120 + (index % 9) * 0.2,
                            "errorRate": 0.01 + (index % 3) * 0.001,
                        }
                    )

            metadata = train_model(data_path, model_path, contamination=0.05)

            metadata_path = model_path.with_suffix(".json")
            self.assertTrue(model_path.is_file())
            self.assertTrue(metadata_path.is_file())
            saved_metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
            model, threshold, contamination = load_artifacts(model_path)
            self.assertEqual(saved_metadata["contamination"], 0.05)
            self.assertEqual(saved_metadata["training_rows"], 30)
            self.assertEqual(saved_metadata["window_seconds"], 60)
            self.assertEqual(saved_metadata["threshold"], metadata["threshold"])
            self.assertEqual(threshold, metadata["threshold"])
            self.assertEqual(contamination, 0.05)
            self.assertEqual(
                set(model.named_steps),
                {"scaler", "isolation_forest"},
            )

    def test_rejects_invalid_contamination(self) -> None:
        with self.assertRaisesRegex(ValueError, "contamination"):
            train_model(Path("missing.csv"), Path("model.joblib"), contamination=0.6)


if __name__ == "__main__":
    unittest.main()
