"""Kafka consumer — receives events, persists, validates, predicts, stores results.

PDF §Step 6 contract (strict order):
  1. Receive streaming event.
  2. Store the **raw** event in `raw_happiness_events` BEFORE any transformation.
  3. Validate the event schema.
  4. Ensure feature ordering consistency (uses `model_meta.json`).
  5. Load the serialized model (once at startup).
  6. Generate prediction.
  7. Store the prediction result in `fact_predictions`.

Invalid events:
  * are still persisted in `raw_happiness_events` (with the appropriate status),
  * are NOT used for prediction,
  * MUST NOT crash the pipeline.

Run (from the host):
    python kafka/consumer.py
"""
from __future__ import annotations

import argparse
import json
import logging
import math
import signal
import sys
import time
from datetime import date
from pathlib import Path
from typing import Any

import joblib
import pandas as pd
import psycopg2
from psycopg2.extras import Json
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

PROJECT_ROOT = Path(__file__).resolve().parent.parent
MODEL_PATH   = PROJECT_ROOT / "models" / "model.pkl"
META_PATH    = PROJECT_ROOT / "models" / "model_meta.json"

TOPIC          = "happiness-predictions"
DEFAULT_BROKER = "localhost:9092"
DEFAULT_PG     = "host=localhost port=5432 dbname=happiness_db user=happiness password=happiness"

REQUIRED_FIELDS = {
    "country": str,
    "year":    (int,),
    "gdp":         (int, float),
    "family":      (int, float),
    "health":      (int, float),
    "freedom":     (int, float),
    "generosity":  (int, float),
    "corruption":  (int, float),
    "actual_happiness_score": (int, float),
}
NUMERIC_FIELDS  = ["gdp", "family", "health", "freedom", "generosity", "corruption",
                   "actual_happiness_score"]
VALUE_RANGES = {
    "gdp":         (0.0, 5.0),
    "family":      (0.0, 5.0),
    "health":      (0.0, 5.0),
    "freedom":     (0.0, 5.0),
    "generosity":  (0.0, 5.0),
    "corruption":  (0.0, 5.0),
    "actual_happiness_score": (0.0, 10.0),
}

STATUS_VALID            = "VALID"
STATUS_INVALID_SCHEMA   = "INVALID_SCHEMA"
STATUS_INVALID_VALUES   = "INVALID_VALUES"
STATUS_PREDICTION_ERROR = "PREDICTION_ERROR"
STATUS_PENDING          = "PENDING"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s | %(message)s",
)
log = logging.getLogger("consumer")


# ---------------------------------------------------------------------------
# Validation
# ---------------------------------------------------------------------------
def validate_event(event: Any) -> tuple[str, str | None]:
    """Return (status, error_message). status is one of the STATUS_* constants."""
    if not isinstance(event, dict):
        return STATUS_INVALID_SCHEMA, "event is not a JSON object"

    for field, expected in REQUIRED_FIELDS.items():
        if field not in event:
            return STATUS_INVALID_SCHEMA, f"missing field: {field}"
        if not isinstance(event[field], expected):
            return STATUS_INVALID_SCHEMA, (
                f"field {field} has type {type(event[field]).__name__}, "
                f"expected {expected}"
            )

    for field in NUMERIC_FIELDS:
        value = event[field]
        if isinstance(value, bool):
            return STATUS_INVALID_VALUES, f"field {field} must not be boolean"
        if math.isnan(value) or math.isinf(value):
            return STATUS_INVALID_VALUES, f"field {field} is NaN/Inf"
        lo, hi = VALUE_RANGES[field]
        if not (lo <= value <= hi):
            return STATUS_INVALID_VALUES, (
                f"field {field}={value} is outside the expected range [{lo}, {hi}]"
            )

    return STATUS_VALID, None


# ---------------------------------------------------------------------------
# Database helpers
# ---------------------------------------------------------------------------
def get_or_create_country(cur, name: str) -> int:
    cur.execute(
        """
        INSERT INTO dim_country (country_name) VALUES (%s)
        ON CONFLICT (country_name) DO UPDATE SET country_name = EXCLUDED.country_name
        RETURNING country_id;
        """,
        (name,),
    )
    return cur.fetchone()[0]


def get_or_create_date(cur, year: int) -> int:
    full_date = date(int(year), 1, 1)
    cur.execute(
        """
        INSERT INTO dim_date (full_date, year, month, day)
        VALUES (%s, %s, %s, %s)
        ON CONFLICT (full_date) DO UPDATE SET full_date = EXCLUDED.full_date
        RETURNING date_id;
        """,
        (full_date, full_date.year, full_date.month, full_date.day),
    )
    return cur.fetchone()[0]


def _jsonb_safe(value: Any) -> Any:
    """Sanitize values that PostgreSQL's JSONB cannot store (NaN, ±Inf -> None).

    The Kafka producer may intentionally emit malformed payloads (NaN, Inf) to
    exercise validation. We persist the raw event anyway, but those non-finite
    floats are replaced with null in JSONB and the original payload string is
    preserved verbatim in ``error_message`` for debugging.
    """
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if isinstance(value, dict):
        return {k: _jsonb_safe(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_jsonb_safe(v) for v in value]
    return value


def insert_raw_event(cur, payload: Any, status: str, error: str | None) -> int:
    safe_payload = _jsonb_safe(payload)
    cur.execute(
        """
        INSERT INTO raw_happiness_events (payload, processing_status, error_message)
        VALUES (%s, %s, %s) RETURNING raw_event_id;
        """,
        (Json(safe_payload), status, error),
    )
    return cur.fetchone()[0]


def update_raw_status(cur, raw_event_id: int, status: str, error: str | None) -> None:
    cur.execute(
        "UPDATE raw_happiness_events SET processing_status = %s, error_message = %s "
        "WHERE raw_event_id = %s;",
        (status, error, raw_event_id),
    )


def insert_prediction(cur, raw_event_id: int, country_id: int, date_id: int,
                      actual: float, predicted: float) -> None:
    error = (actual - predicted) if actual is not None else None
    cur.execute(
        """
        INSERT INTO fact_predictions
          (raw_event_id, country_id, date_id, actual_score, predicted_score, prediction_error)
        VALUES (%s, %s, %s, %s, %s, %s);
        """,
        (raw_event_id, country_id, date_id, actual, predicted, error),
    )


# ---------------------------------------------------------------------------
# Connection bootstrap (with retries)
# ---------------------------------------------------------------------------
def connect_kafka(bootstrap: str, group_id: str, topic: str,
                  retries: int = 10, delay: float = 3.0) -> KafkaConsumer:
    for attempt in range(1, retries + 1):
        try:
            return KafkaConsumer(
                topic,
                bootstrap_servers=bootstrap,
                group_id=group_id,
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
            )
        except NoBrokersAvailable:
            log.warning("Kafka not ready (attempt %d/%d), retrying in %.0fs",
                        attempt, retries, delay)
            time.sleep(delay)
    log.error("Could not connect to Kafka at %s", bootstrap)
    sys.exit(1)


def connect_postgres(dsn: str, retries: int = 10, delay: float = 3.0):
    for attempt in range(1, retries + 1):
        try:
            conn = psycopg2.connect(dsn)
            conn.autocommit = False
            return conn
        except psycopg2.OperationalError as exc:
            log.warning("Postgres not ready (%s) — retry %d/%d", exc, attempt, retries)
            time.sleep(delay)
    log.error("Could not connect to Postgres at %s", dsn)
    sys.exit(1)


# ---------------------------------------------------------------------------
# Main loop
# ---------------------------------------------------------------------------
def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--bootstrap", default=DEFAULT_BROKER)
    p.add_argument("--topic",     default=TOPIC)
    p.add_argument("--group",     default="happiness-consumer")
    p.add_argument("--dsn",       default=DEFAULT_PG)
    p.add_argument("--model",     default=str(MODEL_PATH))
    p.add_argument("--meta",      default=str(META_PATH))
    args = p.parse_args()

    log.info("Loading model from %s", args.model)
    model = joblib.load(args.model)
    meta  = json.loads(Path(args.meta).read_text())
    feature_order = meta["feature_order"]
    log.info("Model loaded. feature_order=%s", feature_order)

    consumer = connect_kafka(args.bootstrap, args.group, args.topic)
    conn     = connect_postgres(args.dsn)

    stop = {"flag": False}
    def _graceful(*_):
        stop["flag"] = True
        log.info("Stop requested, finishing current message...")
    signal.signal(signal.SIGINT,  _graceful)
    signal.signal(signal.SIGTERM, _graceful)

    log.info("Consumer running. Topic=%s  group=%s", args.topic, args.group)

    seen = valid = invalid = pred_err = 0
    try:
        for msg in consumer:
            if stop["flag"]:
                break
            seen += 1
            payload = msg.value
            log.info("recv  offset=%s key=%s", msg.offset, msg.key)

            with conn.cursor() as cur:
                # 1. Persist raw event first (PDF requirement).
                raw_id = insert_raw_event(cur, payload, STATUS_PENDING, None)
                conn.commit()

                # 2. Validate.
                status, err = validate_event(payload)
                if status != STATUS_VALID:
                    update_raw_status(cur, raw_id, status, err)
                    conn.commit()
                    invalid += 1
                    log.warning("INVALID raw_event_id=%s status=%s err=%s",
                                raw_id, status, err)
                    continue

                # 3. Predict (consistent feature ordering).
                try:
                    feature_vec = pd.DataFrame(
                        [[float(payload[f]) for f in feature_order]],
                        columns=feature_order,
                    )
                    predicted = float(model.predict(feature_vec)[0])
                except Exception as exc:
                    update_raw_status(cur, raw_id, STATUS_PREDICTION_ERROR, str(exc))
                    conn.commit()
                    pred_err += 1
                    log.exception("Prediction failed for raw_event_id=%s", raw_id)
                    continue

                # 4. Store prediction.
                country_id = get_or_create_country(cur, payload["country"])
                date_id    = get_or_create_date(cur, int(payload["year"]))
                actual     = float(payload.get("actual_happiness_score")) \
                    if payload.get("actual_happiness_score") is not None else None
                insert_prediction(cur, raw_id, country_id, date_id, actual, predicted)
                update_raw_status(cur, raw_id, STATUS_VALID, None)
                conn.commit()
                valid += 1
                log.info("OK    raw_event_id=%s predicted=%.4f actual=%s",
                         raw_id, predicted, actual)
    finally:
        log.info("Stopping. seen=%d valid=%d invalid=%d pred_err=%d",
                 seen, valid, invalid, pred_err)
        consumer.close()
        conn.close()


if __name__ == "__main__":
    main()
