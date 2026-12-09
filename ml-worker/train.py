from __future__ import annotations

import argparse
import csv
import json
import logging
import os
from pathlib import Path
from typing import Any

import joblib
import numpy as np
from sklearn.ensemble import IsolationForest
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

from config import PROJECT_ROOT
from features import (
    FEATURE_COLUMNS,
    WINDOW_SECONDS,
    feature_vector,
    metric_event_from_csv,
    training_feature_rows,
)

LOGGER = logging.getLogger("opspulse.train")
DEFAULT_MODEL = Path(__file__).resolve().parent / "models" / "isolation-forest.joblib"


def load_training_events(path: Path) -> list[dict[str, Any]]:
    with path.open(newline="", encoding="utf-8") as csv_file:
        reader = csv.DictReader(csv_file)
        missing_columns = set(
            ("eventId", "time", "service", "cpu", "memory", "latencyMs", "errorRate")
        ).difference(reader.fieldnames or [])
        if missing_columns:
            raise ValueError(
                f"Training CSV is missing columns: {', '.join(sorted(missing_columns))}."
            )
        return [metric_event_from_csv(row) for row in reader]


def validate_contamination(contamination: float) -> None:
    if not np.isfinite(contamination) or not 0 < contamination <= 0.5:
        raise ValueError("contamination must be greater than 0 and at most 0.5.")


def train_model(
    data_path: Path,
    model_path: Path,
    contamination: float = 0.01,
    random_state: int = 42,
) -> dict[str, Any]:
    validate_contamination(contamination)
    raw_events = load_training_events(data_path)
    rows = training_feature_rows(raw_events)
    if len(rows) < 10:
        raise ValueError(
            "Training data must contain at least 10 full-window feature rows."
        )

    matrix = np.asarray(
        [feature_vector(row) for row in rows],
        dtype=np.float64,
    )
    model = Pipeline(
        [
            ("scaler", StandardScaler()),
            (
                "isolation_forest",
                IsolationForest(
                    contamination=contamination,
                    n_estimators=200,
                    random_state=random_state,
                ),
            ),
        ]
    )
    model.fit(matrix)
    decision_scores = model.decision_function(matrix)
    threshold = float(np.quantile(decision_scores, contamination))

    model_path.parent.mkdir(parents=True, exist_ok=True)
    joblib.dump(model, model_path)
    metadata = {
        "schema_version": 1,
        "model_file": model_path.name,
        "contamination": contamination,
        "threshold": threshold,
        "score_method": "pipeline.decision_function; lower is more anomalous",
        "window_seconds": WINDOW_SECONDS,
        "feature_columns": list(FEATURE_COLUMNS),
        "training_rows": int(matrix.shape[0]),
        "random_state": random_state,
    }
    metadata_path = model_path.with_suffix(".json")
    temporary_metadata_path = metadata_path.with_suffix(".json.tmp")
    temporary_metadata_path.write_text(
        json.dumps(metadata, indent=2) + "\n",
        encoding="utf-8",
    )
    temporary_metadata_path.replace(metadata_path)
    LOGGER.info(
        "Trained Isolation Forest with %d rows; contamination=%s threshold=%s",
        matrix.shape[0],
        contamination,
        threshold,
    )
    return metadata


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Train the Isolation Forest from clean metric CSV data."
    )
    parser.add_argument(
        "--data",
        type=Path,
        default=Path(__file__).resolve().parent / "data" / "clean_metrics.csv",
        help="Clean raw metrics CSV produced by export_data.py.",
    )
    parser.add_argument(
        "--model",
        type=Path,
        default=Path(os.getenv("ML_MODEL_PATH", str(DEFAULT_MODEL))),
        help="Destination joblib model path.",
    )
    parser.add_argument(
        "--contamination",
        type=float,
        default=float(os.getenv("ML_CONTAMINATION", "0.01")),
        help="Expected outlier fraction; saved with the score threshold.",
    )
    parser.add_argument("--random-state", type=int, default=42)
    return parser.parse_args()


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    args = parse_args()
    data_path = args.data
    model_path = args.model
    if not data_path.is_absolute():
        data_path = PROJECT_ROOT / data_path
    if not model_path.is_absolute():
        model_path = PROJECT_ROOT / model_path
    metadata = train_model(
        data_path=data_path,
        model_path=model_path,
        contamination=args.contamination,
        random_state=args.random_state,
    )
    LOGGER.info(
        "Saved model=%s metadata=%s",
        model_path,
        model_path.with_suffix(".json"),
    )


if __name__ == "__main__":
    main()
