"""Kill the Flink worker under load, then account for every trade.

    make chaos        (about a minute; needs the simulator and jobs running)

Passes only if, for every trade sent from just before the failure until after
the recovery:
  - it reached processed-trades exactly once
  - the 1-second windows in TimescaleDB match a recount from the raw trades
  - every malformed message sent meanwhile reached the dead-letter queue
"""
from __future__ import annotations

import io
import json
import struct
import subprocess
import sys
import time
import uuid
from collections import Counter, defaultdict
from collections.abc import Callable
from concurrent.futures import ProcessPoolExecutor
from typing import NamedTuple

import psycopg2
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.schema_registry import SchemaRegistryClient
from fastavro import parse_schema, schemaless_reader

from simulator import config
from simulator.bad_messages import messages

WORKER = "pulsetrader-taskmanager"
RAW, PROCESSED, DEAD_LETTERS = config.RAW_TRADES_TOPIC, "processed-trades", "dead-letter-queue"
RECOVERY_TIMEOUT = 150
Offsets = dict[int, int]


class Result(NamedTuple):
    trades: int
    windows: int
    malformed: int
    problems: dict[str, int]    # what was checked, and how many failed

    @property
    def passed(self) -> bool:
        return self.trades > 0 and not any(self.problems.values())


def end_offsets(topic: str) -> Offsets:
    consumer = Consumer({"bootstrap.servers": config.KAFKA_BOOTSTRAP, "group.id": "chaos"})
    partitions = consumer.list_topics(topic, timeout=10).topics[topic].partitions
    ends = {p: consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)[1] for p in partitions}
    consumer.close()
    return ends


def read(topic: str, start: Offsets):
    """Every committed, decodable record from `start` to the end of the topic."""
    registry, schemas = SchemaRegistryClient({"url": config.SCHEMA_REGISTRY_URL}), {}
    consumer = Consumer({
        "bootstrap.servers": config.KAFKA_BOOTSTRAP, "group.id": f"chaos-{uuid.uuid4()}",
        "isolation.level": "read_committed", "enable.auto.commit": False, "enable.partition.eof": True,
    })
    waiting = set(start)
    consumer.assign([TopicPartition(topic, p, offset) for p, offset in start.items()])
    deadline = time.time() + 60
    while waiting:
        if time.time() > deadline:
            raise SystemExit(f"timed out reading {topic}")
        for m in consumer.consume(10_000, 0.5):
            if m.error():    # end of this partition
                waiting.discard(m.partition())
                continue
            value = m.value()
            try:
                schema_id = struct.unpack(">I", value[1:5])[0]
                if schema_id not in schemas:
                    schemas[schema_id] = parse_schema(json.loads(registry.get_schema(schema_id).schema_str))
                yield schemaless_reader(io.BytesIO(value[5:]), schemas[schema_id])
            except Exception:
                continue     # one of the malformed messages
    consumer.close()


def raw_trades(start: Offsets, t1: int, t2: int) -> tuple[Counter, dict]:
    """Ids of valid trades, and the 1s windows they should produce."""
    ids, windows = Counter(), defaultdict(lambda: [0, 0])
    for t in read(RAW, start):
        if t1 <= t["timestamp"] < t2 and t["price"] > 0 and t["quantity"] > 0 and t["symbol"]:
            ids[t["event_id"]] += 1
            window = windows[t["symbol"], t["timestamp"] // 1000]
            window[0] += 1
            window[1] += t["quantity"]
    return ids, {k: tuple(v) for k, v in windows.items()}


def processed_trades(start: Offsets, t1: int, t2: int) -> Counter:
    return Counter(t["event_id"] for t in read(PROCESSED, start) if t1 <= t["timestamp"] < t2)


def stored_windows(t1: int, t2: int) -> dict:
    with psycopg2.connect(host="localhost", port=15432, dbname="pulsetrader",
                          user="pulsetrader", password="pulsetrader") as db, db.cursor() as cursor:
        cursor.execute(
            "SELECT symbol, extract(epoch FROM time)::bigint, trade_count, volume FROM trade_metrics "
            "WHERE window_size = '1s' AND time >= to_timestamp(%s) AND time < to_timestamp(%s)",
            (t1 / 1000, t2 / 1000),
        )
        return {(symbol, second): (count, volume) for symbol, second, count, volume in cursor}


def docker(action: str) -> None:
    subprocess.run(["docker", action, WORKER], check=True, capture_output=True)


def run(on_step: Callable[[str], None] = lambda step: None) -> Result:
    """`on_step` is told when each part of the test happens (see demo/record.py)."""
    registry = SchemaRegistryClient({"url": config.SCHEMA_REGISTRY_URL})
    latest = registry.get_latest_version(f"{RAW}-value")
    producer, sent_bad = Producer({"bootstrap.servers": config.KAFKA_BOOTSTRAP}), Counter()

    def send_bad_messages() -> None:
        for reason, value in messages(json.loads(latest.schema.schema_str), latest.schema_id, int(time.time() * 1000)):
            producer.produce(RAW, value=value)
            sent_bad[reason] += 1
        producer.flush(10)

    before = {topic: end_offsets(topic) for topic in (RAW, PROCESSED, DEAD_LETTERS)}
    time.sleep(4)
    t1 = int(time.time()) * 1000    # whole seconds, so whole windows
    if not stored_windows(t1 - 20_000, t1):
        raise SystemExit("No recent results in the database. Run `make simulate` and `make jobs` first.")

    on_step("malformed")
    send_bad_messages()
    time.sleep(5)
    print("killing the Flink worker", flush=True)
    on_step("killed")
    docker("kill")
    send_bad_messages()
    time.sleep(6)
    docker("start")
    on_step("restarted")
    send_bad_messages()
    print("worker restarted, waiting for the jobs to catch up", flush=True)

    restarted, symbols = time.time(), {s for s, _ in stored_windows(t1 - 20_000, t1)}

    def wait_for_windows_after(ms: int) -> None:
        while {s for s, _ in stored_windows(ms, ms + 600_000)} != symbols:
            if time.time() - restarted > RECOVERY_TIMEOUT:
                raise SystemExit(f"FAILED: no new results {RECOVERY_TIMEOUT}s after the worker came back")
            time.sleep(0.5)

    wait_for_windows_after(int(restarted * 1000))
    print(f"results resumed {time.time() - restarted:.0f}s after the worker came back", flush=True)
    t2 = int(time.time() + 1) * 1000    # include the trades handled while catching up
    wait_for_windows_after(t2)
    on_step("caught_up")
    time.sleep(2)                   # let the normalizer commit its last transaction

    with ProcessPoolExecutor(2) as pool:
        raw = pool.submit(raw_trades, before[RAW], t1, t2)
        processed = pool.submit(processed_trades, before[PROCESSED], t1, t2).result()
        ids, expected = raw.result()
    stored = stored_windows(t1, t2)
    rejected = Counter(letter["reason"] for letter in read(DEAD_LETTERS, before[DEAD_LETTERS]))

    wrong = sum(expected.get(k) != stored.get(k) for k in expected.keys() | stored.keys())
    return Result(len(ids), len(expected), sent_bad.total(), {
        "trades lost": len(ids.keys() - processed.keys()),
        "trades duplicated": sum(n > 1 for n in processed.values()),
        "trades that were never sent": len(processed.keys() - ids.keys()),
        "windows stored wrongly": wrong,
        "malformed messages unaccounted for": ((sent_bad - rejected) + (rejected - sent_bad)).total(),
    })


def main() -> None:
    result = run()
    print(f"\n{result.trades:,} trades, {result.windows:,} windows, {result.malformed} malformed messages")
    for name, count in result.problems.items():
        print(f"  {'FAIL' if count else 'ok  '} {count:>6,} {name}")
    sys.exit(0 if result.passed else 1)


if __name__ == "__main__":
    main()
