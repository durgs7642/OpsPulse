import os
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[1]
load_dotenv(PROJECT_ROOT / ".env")


def kafka_bootstrap_servers() -> list[str]:
    raw_brokers = os.getenv("KAFKA_BROKERS", "localhost:9092")
    brokers = [broker.strip() for broker in raw_brokers.split(",")]
    if not brokers or any(not broker for broker in brokers):
        raise ValueError("KAFKA_BROKERS must contain broker addresses.")
    return brokers
