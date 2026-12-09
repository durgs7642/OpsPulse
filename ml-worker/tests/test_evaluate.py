from __future__ import annotations

import tempfile
import unittest
import uuid
from datetime import datetime, timezone
from io import StringIO
from pathlib import Path

from evaluate import (
    Anomaly,
    FaultWindow,
    evaluate,
    load_anomalies,
    load_ground_truth,
    main,
    parse_timestamp,
    render_markdown,
)

EVALUATION_START = datetime(2026, 12, 9, 20, 0, tzinfo=timezone.utc)
EVALUATION_END = datetime(2026, 12, 9, 21, 0, tzinfo=timezone.utc)


def fault(
    service: str = "auth",
    fault_type: str = "error_burst",
    start: datetime = datetime(2026, 12, 9, 20, 1, tzinfo=timezone.utc),
    end: datetime = datetime(2026, 12, 9, 20, 3, tzinfo=timezone.utc),
) -> FaultWindow:
    return FaultWindow(str(uuid.uuid4()), service, fault_type, start, end)


def anomaly(
    detector: str,
    service: str = "auth",
    observed_at: datetime = datetime(2026, 12, 9, 20, 2, tzinfo=timezone.utc),
    detected_at: datetime | None = None,
) -> Anomaly:
    return Anomaly(
        str(uuid.uuid4()),
        detector,
        service,
        observed_at,
        detected_at or observed_at,
    )


class EvaluateTests(unittest.TestCase):
    def test_computes_episode_metrics_and_first_detection_delay(self) -> None:
        first_fault = fault()
        second_fault = fault(service="inventory")
        alerts = [
            anomaly(
                "zscore",
                observed_at=datetime(2026, 12, 9, 20, 1, 30, tzinfo=timezone.utc),
                detected_at=datetime(2026, 12, 9, 20, 1, 35, tzinfo=timezone.utc),
            ),
            anomaly("zscore", observed_at=datetime(2026, 12, 9, 20, 2, tzinfo=timezone.utc)),
            anomaly("zscore", service="payment", observed_at=datetime(2026, 12, 9, 20, 5, tzinfo=timezone.utc)),
        ]

        result = evaluate(
            [first_fault, second_fault],
            alerts,
            EVALUATION_START,
            EVALUATION_END,
        )["zscore"]

        self.assertEqual(result.total_faults, 2)
        self.assertEqual(result.detected_faults, 1)
        self.assertEqual(result.false_alerts, 1)
        self.assertAlmostEqual(result.precision, 0.5)
        self.assertAlmostEqual(result.recall, 0.5)
        self.assertAlmostEqual(result.f1, 0.5)
        self.assertEqual(result.mean_detection_delay_seconds, 35)

    def test_cascading_fault_covers_order_and_interval_end_is_exclusive(self) -> None:
        cascading_fault = fault(service="payment", fault_type="cascading_failure")
        results = evaluate(
            [cascading_fault],
            [
                anomaly(
                    "iforest",
                    service="order",
                    observed_at=datetime(2026, 12, 9, 20, 2, 30, tzinfo=timezone.utc),
                ),
                anomaly(
                    "iforest",
                    service="payment",
                    observed_at=cascading_fault.end,
                ),
            ],
            EVALUATION_START,
            EVALUATION_END,
        )["iforest"]

        self.assertEqual(results.detected_faults, 1)
        self.assertEqual(results.false_alerts, 1)
        self.assertEqual(results.mean_detection_delay_seconds, 90)

    def test_evaluation_interval_excludes_faults_that_started_before_it(self) -> None:
        earlier_fault = fault(start=datetime(2026, 12, 9, 19, 59, tzinfo=timezone.utc))
        results = evaluate(
            [earlier_fault],
            [anomaly("zscore")],
            EVALUATION_START,
            EVALUATION_END,
        )["zscore"]

        self.assertEqual(results.total_faults, 0)
        self.assertEqual(results.detected_faults, 0)
        self.assertEqual(results.recall, 0)

    def test_empty_detector_metrics_render_as_zero_and_n_a_delay(self) -> None:
        results = evaluate([], [], EVALUATION_START, EVALUATION_END)
        table = render_markdown(results)

        self.assertIn("| zscore | 0.000 | 0.000 | 0.000 | 0 | n/a |", table)
        self.assertIn("| iforest | 0.000 | 0.000 | 0.000 | 0 | n/a |", table)

    def test_rejects_timezone_naive_evaluation_interval(self) -> None:
        with self.assertRaisesRegex(ValueError, "include a timezone"):
            parse_timestamp("2026-12-09T20:00:00", "--start-time")

    def test_loads_ground_truth_csv_and_deduplicates_anomaly_ids(self) -> None:
        fault_id = str(uuid.uuid4())
        anomaly_id = str(uuid.uuid4())
        with tempfile.TemporaryDirectory() as temporary_directory:
            directory = Path(temporary_directory)
            truth_path = directory / "ground_truth.csv"
            truth_path.write_text(
                "ground_truth_id,service,fault_type,start_time,end_time\n"
                f"{fault_id},auth,error_burst,2026-12-09T20:01:00Z,2026-12-09T20:03:00Z\n",
                encoding="utf-8",
            )
            anomaly_record = (
                '{"anomalyId":"'
                + anomaly_id
                + '","detector":"zscore","service":"auth","observedAt":"2026-12-09T20:02:00Z","detectedAt":"2026-12-09T20:02:01Z"}'
            )
            anomalies_path = directory / "anomalies.jsonl"
            anomalies_path.write_text(
                anomaly_record + "\n" + anomaly_record + "\n",
                encoding="utf-8",
            )

            self.assertEqual(len(load_ground_truth(truth_path)), 1)
            self.assertEqual(len(load_anomalies(anomalies_path)), 1)

    def test_rejects_invalid_anomaly_records(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_directory:
            path = Path(temporary_directory) / "anomalies.jsonl"
            path.write_text('{"detector":"unknown"}\n', encoding="utf-8")

            with self.assertRaisesRegex(ValueError, "anomalyId"):
                load_anomalies(path)

    def test_cli_prints_and_saves_the_markdown_comparison(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_directory:
            directory = Path(temporary_directory)
            truth_path = directory / "ground_truth.csv"
            truth_path.write_text(
                "ground_truth_id,service,fault_type,start_time,end_time\n"
                f"{uuid.uuid4()},auth,error_burst,2026-12-09T20:01:00Z,2026-12-09T20:03:00Z\n",
                encoding="utf-8",
            )
            anomalies_path = directory / "anomalies.jsonl"
            anomalies_path.write_text("", encoding="utf-8")
            output_path = directory / "report.md"
            stdout = StringIO()

            exit_code = main(
                [
                    "--ground-truth",
                    str(truth_path),
                    "--anomalies",
                    str(anomalies_path),
                    "--start-time",
                    "2026-12-09T20:00:00Z",
                    "--end-time",
                    "2026-12-09T21:00:00Z",
                    "--output",
                    str(output_path),
                ],
                output=stdout,
            )

            self.assertEqual(exit_code, 0)
            self.assertIn("| Detector | Precision | Recall |", stdout.getvalue())
            self.assertEqual(output_path.read_text(encoding="utf-8"), stdout.getvalue())


if __name__ == "__main__":
    unittest.main()
