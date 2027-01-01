"""Send a few malformed trades, to see the dead-letter queue at work.

    make bad-messages

Sends one message for each way the normalizer can reject a trade (and two kinds
of undecodable ones). Good trades keep flowing around them.
"""
from __future__ import annotations

import io
import json
import struct
import time
import uuid

from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from fastavro import parse_schema, schemaless_writer

from simulator import config


def messages(schema: dict, schema_id: int, now_ms: int) -> list[tuple[str, bytes]]:
    """(expected reject reason, message value) pairs."""
    parsed = parse_schema(schema)

    def encode(**changes) -> bytes:
        trade = {
            "event_id": str(uuid.uuid4()), "symbol": "AAPL", "timestamp": now_ms, "price": 100.0,
            "quantity": 1, "side": "BUY", "trader_id": "T-00000", "exchange": "NASDAQ",
            "order_type": "MARKET",
        } | changes
        out = io.BytesIO()
        out.write(b"\0" + struct.pack(">I", schema_id))   # Confluent wire format
        schemaless_writer(out, parsed, trade)
        return out.getvalue()

    return [
        ("UNDECODABLE", b"not avro"),
        ("UNDECODABLE", encode()[:-6]),
        ("MISSING_FIELD", encode(symbol="")),
        ("INVALID_PRICE", encode(price=-1.0)),
        ("INVALID_QUANTITY", encode(quantity=0)),
        ("INVALID_TIMESTAMP", encode(timestamp=now_ms + 3_600_000)),
    ]


def main() -> None:
    registry = SchemaRegistryClient({"url": config.SCHEMA_REGISTRY_URL})
    latest = registry.get_latest_version(f"{config.RAW_TRADES_TOPIC}-value")
    producer = Producer({"bootstrap.servers": config.KAFKA_BOOTSTRAP})
    batch = messages(json.loads(latest.schema.schema_str), latest.schema_id, int(time.time() * 1000))
    for reason, value in batch:
        producer.produce(config.RAW_TRADES_TOPIC, value=value)
        print(f"sent a message that should be rejected as {reason}")
    if producer.flush(10):
        raise SystemExit("Kafka did not accept every message. Is it running (make up)?")


if __name__ == "__main__":
    main()
