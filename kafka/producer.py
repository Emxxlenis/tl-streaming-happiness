"""Kafka producer — streams happiness events to the `happiness-predictions` topic.

Reads `data/streaming/stream_input.csv` (created by the model_training notebook),
serializes each row as JSON matching the contract from PDF §Step 5, and sends it
to Kafka. A small fraction of intentionally malformed events is injected so the
consumer's validation logic can be observed in the database.

Run (from the host):
    python kafka/producer.py
"""
from __future__ import annotations

import argparse
import json
import logging
import random
import sys
import time
from pathlib import Path

import pandas as pd
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

PROJECT_ROOT = Path(__file__).resolve().parent.parent
STREAM_CSV   = PROJECT_ROOT / "data" / "streaming" / "stream_input.csv"

TOPIC          = "happiness-predictions"
DEFAULT_BROKER = "localhost:9092"

FEATURE_FIELDS = ["gdp", "family", "health", "freedom", "generosity", "corruption"]

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s | %(message)s",
)
log = logging.getLogger("producer")


def build_event(row: pd.Series) -> dict:
    """Build the JSON event exactly as specified in PDF §Step 5."""
    return {
        "country": str(row["country"]),
        "year":    int(row["year"]),
        "gdp":         float(row["gdp"]),
        "family":      float(row["family"]),
        "health":      float(row["health"]),
        "freedom":     float(row["freedom"]),
        "generosity":  float(row["generosity"]),
        "corruption":  float(row["corruption"]),
        "actual_happiness_score": float(row["actual_happiness_score"]),
    }


def corrupt(event: dict, mode: str) -> dict:
    """Produce a deliberately malformed copy of an event for validation testing."""
    bad = dict(event)
    if mode == "missing_field":
        bad.pop("gdp", None)
    elif mode == "wrong_type":
        bad["family"] = "not-a-number"
    elif mode == "invalid_value":
        bad["health"] = float("nan")
    elif mode == "negative_value":
        bad["freedom"] = -5.0
    return bad


def make_producer(bootstrap: str, retries: int = 10, delay: float = 3.0) -> KafkaProducer:
    """Connect to Kafka with a few retries — useful right after docker compose up."""
    for attempt in range(1, retries + 1):
        try:
            return KafkaProducer(
                bootstrap_servers=bootstrap,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8") if k else None,
                acks="all",
                retries=3,
            )
        except NoBrokersAvailable:
            log.warning("Kafka not ready (attempt %d/%d), retrying in %.0fs", attempt, retries, delay)
            time.sleep(delay)
    log.error("Could not connect to Kafka at %s", bootstrap)
    sys.exit(1)


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--bootstrap", default=DEFAULT_BROKER, help="Kafka bootstrap server")
    p.add_argument("--topic",     default=TOPIC)
    p.add_argument("--input",     default=str(STREAM_CSV))
    p.add_argument("--sleep",     type=float, default=0.4, help="seconds between messages")
    p.add_argument("--limit",     type=int,   default=0,   help="max messages (0 = all)")
    p.add_argument("--corrupt-pct", type=float, default=0.08,
                   help="fraction of events that should be malformed (0–1)")
    p.add_argument("--seed", type=int, default=42)
    args = p.parse_args()

    random.seed(args.seed)

    df = pd.read_csv(args.input)
    if args.limit > 0:
        df = df.head(args.limit)
    log.info("Streaming %d events from %s to topic %s", len(df), args.input, args.topic)

    producer = make_producer(args.bootstrap)
    corruption_modes = ["missing_field", "wrong_type", "invalid_value", "negative_value"]

    sent_ok = sent_bad = 0
    for _, row in df.iterrows():
        event = build_event(row)
        if random.random() < args.corrupt_pct:
            event = corrupt(event, random.choice(corruption_modes))
            sent_bad += 1
            tag = "BAD "
        else:
            sent_ok += 1
            tag = "OK  "

        future = producer.send(args.topic, key=event.get("country", "unknown"), value=event)
        future.get(timeout=10)
        log.info("%s sent country=%s year=%s", tag, event.get("country"), event.get("year"))
        time.sleep(args.sleep)

    producer.flush()
    producer.close()
    log.info("Done. ok=%d bad=%d total=%d", sent_ok, sent_bad, sent_ok + sent_bad)


if __name__ == "__main__":
    main()
