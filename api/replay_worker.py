"""Reads past trades from Kafka and works everything out again, for api/replay.py.

Its own process, because 50,000 trades a second would hold up the live prices.
Takes the start time as its argument and the detector's preparation on stdin.
Prints a line for every 100 ms of trading: the time, a space, and a message.
It works ahead until the pipe is full. After that, printing waits for the reader.
"""
from __future__ import annotations

import json
import os
import sys
import time
from collections import deque
from collections.abc import Callable, Iterator

from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition

from api.avro import Decoder
from api.live import message
from api.models import Anomaly, Metric
from api.prices import KAFKA, TOPIC, LatestPrices
from pipeline.aggregator import Aggregator

FRAME_MS = 100
# Working ahead as fast as possible would take Kafka's attention from the live prices.
MAX_SPEED = 10
# Newer trades may not be committed yet.
SETTLE_MS = 5_000


class ReplayError(Exception):
    """Something to tell the viewer."""


DELETED = "Kafka has deleted the trades from this time. Pick a later start."


def open_consumer() -> Consumer:
    return Consumer({
        "bootstrap.servers": KAFKA,
        "group.id": "pulsetrader-replay",   # required, but nothing is committed
        "enable.auto.commit": False,
        "enable.partition.eof": True,
        "auto.offset.reset": "error",       # rather than skip ahead if the trades are deleted
        "isolation.level": "read_committed",
        # Don't fetch far ahead, which would slow down everyone else. By default, a
        # consumer with this much waiting doesn't look again for a second.
        "fetch.message.max.bytes": 256 * 1024,
        "queued.max.messages.kbytes": 1024,
        "fetch.queue.backoff.ms": 20,
        "fetch.wait.max.ms": 50,            # how long an empty partition takes to say so
    })


class Partition:
    """One partition, read up to a given time. Each has its own consumer, so that
    all of them can be kept at the same point in time."""

    def __init__(self, consumer: Consumer, decode: Callable[[bytes], dict]) -> None:
        self._consumer = consumer
        self._decode = decode
        self._waiting: deque = deque()
        self._at_end = False

    def until(self, time_ms: int) -> Iterator[tuple[dict, int]]:
        """Trades that entered Kafka before this, and when."""
        while True:
            while self._waiting:
                entered = self._waiting[0].timestamp()[1]
                if entered >= time_ms:
                    return
                yield self._decode(self._waiting.popleft().value()), entered
            # Wait for one, then take what else is there. Asking for 500 would wait for 500.
            # At the end there is nothing to wait for: newer trades have had SETTLE_MS to get here.
            messages = self._consumer.consume(1, 0 if self._at_end else 10)
            if not messages:
                if self._at_end:
                    return
                raise ReplayError("Kafka isn’t answering.")
            for m in messages + self._consumer.consume(500, 0):
                if m.error() is None:
                    self._at_end = False
                    self._waiting.append(m)
                elif m.error().code() == KafkaError._PARTITION_EOF:
                    self._at_end = True
                elif m.error().code() in (KafkaError.OFFSET_OUT_OF_RANGE, KafkaError._AUTO_OFFSET_RESET):
                    raise ReplayError(DELETED)
                else:
                    raise KafkaException(m.error())


def open_partitions(start_ms: int) -> list[Partition]:
    finder = open_consumer()
    try:
        topic = finder.list_topics(TOPIC, timeout=5).topics[TOPIC]
        if topic.error:
            raise KafkaException(topic.error)
        starts = finder.offsets_for_times([TopicPartition(TOPIC, p, start_ms) for p in topic.partitions], timeout=10)
        for start in starts:
            oldest, _ = finder.get_watermark_offsets(start, timeout=5)
            if start.offset == oldest > 0:
                raise ReplayError(DELETED)      # the first trade wanted may have been before this one
    finally:
        finder.close()
    decode, partitions = Decoder(), []
    for start in starts:
        consumer = open_consumer()
        consumer.assign([start])
        partitions.append(Partition(consumer, decode))
    return partitions


def frames(
    start_ms: int, partitions: list[Partition], prepare: list[tuple],
    now_ms: Callable[[], float] = lambda: time.time() * 1000,
) -> Iterator[tuple[int, str]]:
    """Everything that became known in each 100 ms, from a whole minute onwards."""
    at = start_ms
    latest, aggregator = LatestPrices(), Aggregator(clock=lambda: at / 1000)
    for window in prepare:
        aggregator.prepare(*window)
    while True:
        at += FRAME_MS
        while (early := at + SETTLE_MS - now_ms()) > 0:
            time.sleep(early / 1000)
        for partition in partitions:
            for trade, entered in partition.until(at):
                if trade["timestamp"] >= start_ms:      # or it belongs to a window before the start
                    aggregator.process(trade)
                    latest.add(trade["symbol"], trade["timestamp"], trade["price"], entered)
        metrics, alerts = aggregator.flush()
        parts = [f'"at":{at}']
        if latest.changed:
            parts.append(f'"prices":{latest.take()[0]}')
        if metrics:
            parts.append(f'"metrics":{message([row(Metric, m) for m in metrics])}')
        if alerts:
            parts.append(f'"anomalies":{message([row(Anomaly, a) for a in alerts])}')
        yield at, "{" + ",".join(parts) + "}"


def row(model: type[Metric] | type[Anomaly], values: tuple) -> Metric | Anomaly:
    """Database rows have the columns in the same order as the models' fields."""
    return model(**dict(zip(model.model_fields, values, strict=True)))


def main() -> None:
    os.nice(10)     # the live prices come first
    start_ms = int(sys.argv[1])
    prepare = json.load(sys.stdin)
    began = time.monotonic()
    try:
        for at, text in frames(start_ms, open_partitions(start_ms), prepare):
            print(at, text, flush=True)
            time.sleep(max(0.0, began + FRAME_MS / 1000 / MAX_SPEED - time.monotonic()))
            began = time.monotonic()
    except BrokenPipeError:
        os.dup2(os.open(os.devnull, os.O_WRONLY), sys.stdout.fileno())      # the viewer left
    except ReplayError as error:
        print(start_ms, json.dumps({"error": str(error)}), flush=True)


if __name__ == "__main__":
    main()
