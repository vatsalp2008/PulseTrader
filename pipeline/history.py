"""Past data from the running pipeline, for the backtest."""
from __future__ import annotations

import time
import uuid

import psycopg2
from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext

from pipeline.backtest import WINDOW_MS, History
from pipeline.db import dsn
from pipeline.detector import Alert
from simulator import config
from simulator.anomaly_injector import MARKET_RESET, Episode

SETTLE_MS = 10_000            # leave out the newest windows, which may not be final
WARMUP_MS = 10 * 60_000       # read this much earlier, so baselines match the live detector's
RESET_MS = 120_000            # how long a restart of the market disturbs the baselines


def known_anomalies(since_ms: int) -> list[Episode]:
    """What the simulator reported injecting, oldest first."""
    topic = config.INJECTED_ANOMALIES_TOPIC
    decode = AvroDeserializer(SchemaRegistryClient({"url": config.SCHEMA_REGISTRY_URL}))
    consumer = Consumer({
        "bootstrap.servers": config.KAFKA_BOOTSTRAP, "group.id": f"backtest-{uuid.uuid4()}",
        "enable.auto.commit": False, "enable.partition.eof": True, "auto.offset.reset": "earliest",
    })
    found: list[Episode] = []
    try:
        consumer.assign(consumer.offsets_for_times([TopicPartition(topic, 0, since_ms)], timeout=10))
        while True:
            message = consumer.poll(10)
            if message is None:
                raise SystemExit(f"timed out reading {topic}")
            if message.error():
                if message.error().code() == KafkaError._PARTITION_EOF:
                    break
                raise KafkaException(message.error())
            found.append(Episode(**decode(message.value(), SerializationContext(topic, MessageField.VALUE))))
    finally:
        consumer.close()
    return sorted(found, key=lambda e: e.start_ms)


def load(hours: float) -> tuple[History, list[Alert]]:
    """Stored windows with the anomalies known to be in them, and the alerts raised at the time."""
    until = int(time.time() * 1000) - SETTLE_MS
    since = until - int(hours * 3_600_000)
    reported = known_anomalies(since)
    if not reported:
        raise SystemExit("The simulator hasn't reported any anomalies in that time. Is it running?")
    # Nothing is known about anomalies before the first report.
    since = max(since, reported[0].start_ms)
    ignored = [(0, since)] + [
        (e.start_ms - WINDOW_MS, e.start_ms + RESET_MS) for e in reported if e.kind == MARKET_RESET]

    with psycopg2.connect(**dsn()) as db, db.cursor() as cursor:
        cursor.execute("""
            SELECT symbol, (extract(epoch FROM time) * 1000)::bigint, trade_count, volume,
                   (avg_price * trade_count)::float8
            FROM trade_metrics WHERE window_size = '1s' AND time >= to_timestamp(%s) AND time < to_timestamp(%s)
            ORDER BY time, symbol""", ((since - WARMUP_MS) / 1000, until / 1000))
        windows = cursor.fetchall()
        cursor.execute("""
            SELECT (extract(epoch FROM time) * 1000)::bigint, symbol, alert_type, severity, z_score::float8,
                   observed::float8, baseline::float8, description
            FROM anomaly_events WHERE time >= to_timestamp(%s) AND time < to_timestamp(%s)
            ORDER BY time, symbol""", (since / 1000, until / 1000))
        alerts = [Alert(*row) for row in cursor]

    episodes = [e for e in reported if e.kind != MARKET_RESET and e.end_ms <= until]
    lost = sum(end - max(start, since) for start, end in ignored if end > since)
    return History(windows, episodes, (until - since - lost) / 60_000, ignored), alerts
