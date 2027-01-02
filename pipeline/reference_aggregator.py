"""Reference aggregator (Python).

Consumes `raw-trades` (Avro), computes 1s, 5s and 1m event-time tumbling-window
metrics per symbol, runs anomaly detection on the 1s windows, and writes both to
TimescaleDB.

This is the DEV / REFERENCE implementation of the stream logic. The Java Flink
jobs (flink_jobs/) are the authoritative production path; this exists to (1)
de-risk and exercise the TimescaleDB write path early, (2) power the dashboard
before Flink is wired in, and (3) serve as a behavioral reference the Flink jobs
are validated against.

The logic is in aggregator.py (windows) and detector.py (anomalies).
"""
from __future__ import annotations

import os
import signal
import time

from confluent_kafka import DeserializingConsumer
from confluent_kafka.error import ConsumeError
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import StringDeserializer

from pipeline.aggregator import Aggregator, is_valid
from pipeline.db import TimescaleWriter

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081")
RAW_TRADES_TOPIC = os.getenv("RAW_TRADES_TOPIC", "raw-trades")
GROUP_ID = os.getenv("AGGREGATOR_GROUP_ID", "pulsetrader-reference-aggregator")
OFFSET_RESET = os.getenv("AGGREGATOR_OFFSET_RESET", "latest")
FLUSH_INTERVAL_S = float(os.getenv("FLUSH_INTERVAL_S", "1.0"))

_RUNNING = True


def _install_signal_handlers() -> None:
    def _stop(signum, _frame):
        global _RUNNING
        _RUNNING = False
        print(f"\n[aggregator] caught signal {signum}, stopping...", flush=True)

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)


def _build_consumer() -> DeserializingConsumer:
    sr = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
    return DeserializingConsumer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP,
            "group.id": GROUP_ID,
            "auto.offset.reset": OFFSET_RESET,
            "key.deserializer": StringDeserializer("utf_8"),
            "value.deserializer": AvroDeserializer(sr),
            "enable.auto.commit": True,
        }
    )


def main() -> None:
    _install_signal_handlers()
    writer = TimescaleWriter()
    consumer = _build_consumer()
    consumer.subscribe([RAW_TRADES_TOPIC])
    agg = Aggregator()

    print(
        f"[aggregator] consuming {RAW_TRADES_TOPIC} @ {KAFKA_BOOTSTRAP} (offset={OFFSET_RESET}) "
        f"-> TimescaleDB; windows=1s,5s,1m",
        flush=True,
    )

    last_flush = time.perf_counter()
    processed = rejected = metrics_written = anomalies_written = 0

    while _RUNNING:
        # A bad record must not stop the pipeline: restarting would only meet the
        # same record again. Count it and move on. (The Flink normalizer also
        # keeps rejects, in the dead-letter queue.)
        try:
            msg = consumer.poll(0.2)
            if msg is not None:
                trade = msg.value()
                if is_valid(trade, time.time() * 1000):
                    agg.process(trade)
                    processed += 1
                else:
                    rejected += 1
        except ConsumeError as exc:
            rejected += 1
            if rejected <= 5:
                print(f"[aggregator] skipped a bad record: {exc}", flush=True)

        now = time.perf_counter()
        if now - last_flush >= FLUSH_INTERVAL_S:
            metrics, alerts = agg.flush()
            writer.write_metrics(metrics)
            writer.write_anomalies(alerts)
            metrics_written += len(metrics)
            anomalies_written += len(alerts)
            print(
                f"[aggregator] processed={processed:,} | metric_rows+={len(metrics)} "
                f"(total {metrics_written:,}) | anomalies+={len(alerts)} "
                f"(total {anomalies_written}) | late={agg.late_dropped} | rejected={rejected}",
                flush=True,
            )
            last_flush = now

    # Write what's open on shutdown. After a restart the rest of each of these
    # windows may arrive; the upsert keeps the fuller version.
    metrics, alerts = agg.flush(force=True)
    writer.write_metrics(metrics)
    writer.write_anomalies(alerts)
    consumer.close()
    writer.close()
    print(
        f"[aggregator] done. metrics_written={metrics_written + len(metrics):,} "
        f"anomalies_written={anomalies_written + len(alerts)}",
        flush=True,
    )


if __name__ == "__main__":
    main()
