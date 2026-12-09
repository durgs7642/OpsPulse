from __future__ import annotations

import json
import logging
import math
import os
import uuid
from collections.abc import Mapping
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import joblib
import numpy as np
from kafka import KafkaConsumer, KafkaProducer
from sklearn.pipeline import Pipeline

from config import kafka_bootstrap_servers
from features import (
    FEATURE_COLUMNS,
    WINDOW_SECONDS,
    RollingFeatureWindow,
    feature_vector,
    most_deviant_metric,
    normalize_metric_event,
)

LOGGER = logging.getLogger("opspulse.ml-worker")
METRICS_TOPIC = "metrics"
ANOMALIES_TOPIC = "anomalies"
DEFAULT_MODEL = Path(__file__).resolve().parent / "models" / "isolation-forest.joblib"


def load_artifacts(
    model_path: Path,
) -> tuple[Pipeline, float, float]:
    metadata_path = model_path.with_suffix(".json")
    if not model_path.is_file():
        raise FileNotFoundError(f"Isolation Forest model not found: {model_path}")
    if not metadata_path.is_file():
        raise FileNotFoundError(f"Model metadata not found: {metadata_path}")

    model = joblib.load(model_path)
    metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
    if not isinstance(metadata, dict):
        raise ValueError("Model metadata must be a JSON object.")
    if not isinstance(model, Pipeline) or not {"scaler", "isolation_forest"}.issubset(
        model.named_steps
    ):
        raise ValueError("Model must be a scaler/Isolation Forest pipeline.")
    if metadata.get("window_seconds") != WINDOW_SECONDS:
        raise ValueError("Model feature window does not match the live worker.")
    if metadata.get("feature_columns") != list(FEATURE_COLUMNS):
        raise ValueError("Model feature columns do not match features.py.")
    contamination = metadata.get("contamination")
    threshold = metadata.get("threshold")
    if (
        isinstance(contamination, bool)
        or not isinstance(contamination, (int, float))
        or not math.isfinite(contamination)
        or not 0 < contamination <= 0.5
    ):
        raise ValueError("Model metadata has an invalid contamination value.")
    if (
        isinstance(threshold, bool)
        or not isinstance(threshold, (int, float))
        or not math.isfinite(threshold)
    ):
        raise ValueError("Model metadata has an invalid decision threshold.")
    return model, float(threshold), float(contamination)


def create_anomaly_event(
    event: Mapping[str, str | float],
    feature_values: Mapping[str, float],
    model: Pipeline,
    threshold: float,
) -> dict[str, Any] | None:
    values = np.asarray([feature_vector(feature_values)], dtype=np.float64)
    decision_score = float(model.decision_function(values)[0])
    if decision_score >= threshold:
        return None

    scaler = model.named_steps["scaler"]
    scaled_features = scaler.transform(values)[0].tolist()
    metric = most_deviant_metric(scaled_features)
    return {
        "schemaVersion": 1,
        "anomalyId": str(uuid.uuid4()),
        "detectedAt": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "service": event["service"],
        "metric": metric,
        "observedAt": event["time"],
        "value": event[metric],
        "score": max(threshold - decision_score, 0.0),
        "detector": "iforest",
    }


def run_worker() -> None:
    model_path = Path(
        os.getenv("ML_MODEL_PATH", str(DEFAULT_MODEL))
    ).expanduser()
    model, threshold, contamination = load_artifacts(model_path)
    group_id = os.getenv("ML_WORKER_GROUP_ID", "opspulse-iforest").strip()
    if not group_id:
        raise ValueError("ML_WORKER_GROUP_ID must not be empty.")

    consumer: KafkaConsumer | None = None
    producer: KafkaProducer | None = None
    windows: dict[str, RollingFeatureWindow] = {}
    try:
        consumer = KafkaConsumer(
            METRICS_TOPIC,
            bootstrap_servers=kafka_bootstrap_servers(),
            group_id=group_id,
            auto_offset_reset="latest",
            enable_auto_commit=False,
        )
        producer = KafkaProducer(
            bootstrap_servers=kafka_bootstrap_servers(),
            acks="all",
            retries=5,
        )
        LOGGER.info(
            "Isolation Forest worker started group=%s threshold=%s contamination=%s",
            group_id,
            threshold,
            contamination,
        )
        for message in consumer:
            if message.value is None:
                raise ValueError(
                    f"Metrics message at {message.partition}:{message.offset} has no value."
                )
            try:
                payload = json.loads(message.value.decode("utf-8"))
                event = normalize_metric_event(payload)
            except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as error:
                raise ValueError(
                    f"Invalid metrics message at {message.partition}:{message.offset}."
                ) from error

            service = str(event["service"])
            window = windows.setdefault(service, RollingFeatureWindow())
            feature_values = window.update(event)
            if window.is_warmed:
                anomaly = create_anomaly_event(
                    event=event,
                    feature_values=feature_values,
                    model=model,
                    threshold=threshold,
                )
                if anomaly is not None:
                    producer.send(
                        ANOMALIES_TOPIC,
                        key=service.encode("utf-8"),
                        value=json.dumps(anomaly, separators=(",", ":")).encode(
                            "utf-8"
                        ),
                    ).get(timeout=10)
                    LOGGER.warning(
                        "Detected anomalous telemetry service=%s metric=%s score=%s",
                        service,
                        anomaly["metric"],
                        anomaly["score"],
                    )

            consumer.commit()
    finally:
        try:
            if producer is not None:
                producer.flush(timeout=10)
                producer.close(timeout=10)
        finally:
            if consumer is not None:
                consumer.close()


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    try:
        run_worker()
    except KeyboardInterrupt:
        LOGGER.info("Isolation Forest worker stopped.")
    except Exception:
        LOGGER.exception("Isolation Forest worker failed.")
        raise


if __name__ == "__main__":
    main()
