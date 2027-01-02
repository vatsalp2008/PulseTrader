"""Live prices, a few milliseconds behind the trades.

The stored results wait for late trades and for Kafka transactions to commit,
which takes seconds. This feed doesn't wait: it reads `processed-trades` before
the normalizer's transaction commits. Such a trade may still be rolled back and
written again after a crash, so the feed carries only each symbol's last price,
where a repeat changes nothing. It is never added up, and never stored.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import threading
import time
from collections import Counter, deque
from collections.abc import Callable

from confluent_kafka import OFFSET_END, Consumer, KafkaException, TopicPartition

from api.avro import Decoder
from api.models import PriceDelay

log = logging.getLogger("pulsetrader.prices")

KAFKA = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
TOPIC = os.getenv("PROCESSED_TRADES_TOPIC", "processed-trades")
MIN_GAP_SECONDS = 0.01      # at most 100 updates a second
RETRY_SECONDS = 2.0


class LatestPrices:
    """The newest price of each symbol, and which trades nobody has been told about."""

    def __init__(self) -> None:
        self.prices: dict[str, float] = {}
        self._traded: dict[str, int] = {}
        self._unsent: list[int] = []

    def add(self, symbol: str, traded_ms: int, price: float, entered_ms: int) -> None:
        """`entered_ms` is when the trade entered Kafka."""
        if traded_ms < self._traded.get(symbol, 0):
            return      # late, or a repeat: a newer price is already showing
        self._traded[symbol] = traded_ms
        self.prices[symbol] = price
        self._unsent.append(entered_ms)

    @property
    def changed(self) -> bool:
        return bool(self._unsent)

    def take(self) -> tuple[str, list[int]]:
        """A message with every price, and when each trade it covers entered Kafka."""
        entered, self._unsent = self._unsent, []
        return json.dumps({"entered": max(entered), "prices": self.prices}, separators=(",", ":")), entered


class PriceDelays:
    """Milliseconds from a trade entering Kafka until its price was sent.

    Counts every trade, not every update: a pause delays many trades but sends
    only one update, and would hardly show if updates were counted.
    """

    WINDOW_SECONDS = 300.0
    SLICE_SECONDS = 5.0

    def __init__(self) -> None:
        self.total: Counter[int] = Counter()
        self._slices: deque[tuple[float, Counter[int]]] = deque()

    def observe(self, entered: list[int], now: float | None = None) -> None:
        now = time.time() if now is None else now
        sent_ms = now * 1000
        delays = Counter(max(0, round(sent_ms - e)) for e in entered)
        self.total.update(delays)
        if not self._slices or now - self._slices[-1][0] >= self.SLICE_SECONDS:
            self._slices.append((now, Counter()))
        self._slices[-1][1].update(delays)

    def summary(self, now: float | None = None) -> PriceDelay | None:
        now = time.time() if now is None else now
        while self._slices and self._slices[0][0] < now - self.WINDOW_SECONDS:
            self._slices.popleft()
        recent: Counter[int] = Counter()
        for _, delays in self._slices:
            recent.update(delays)
        if not recent:
            return None
        trades = recent.total()
        wanted = {"p50_ms": 0.50, "p95_ms": 0.95, "p99_ms": 0.99}
        found, seen = {}, 0
        for delay, n in sorted(recent.items()):
            seen += n
            for name, share in wanted.items():
                if name not in found and seen >= trades * share:
                    found[name] = delay
        return PriceDelay(**found, trades=trades)


class PriceFeed:
    """Follows the newest trades on its own thread."""

    def __init__(self, send: Callable[[str, list[int]], None]) -> None:
        """`send` is called on the event loop that called start()."""
        self._send = send
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name="prices", daemon=True)

    def start(self) -> None:
        self._loop = asyncio.get_running_loop()
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=5)

    def _run(self) -> None:
        failing = False
        while not self._stop.is_set():
            consumer = None
            try:
                consumer = self._open()
                if failing:
                    log.warning("live prices are available again")
                    failing = False
                self._follow(consumer)
            except Exception as error:
                if not failing:
                    log.warning("no live prices: %s", error)
                    failing = True
                self._stop.wait(RETRY_SECONDS)
            finally:
                if consumer is not None:
                    consumer.close()

    def _open(self) -> Consumer:
        consumer = Consumer({
            "bootstrap.servers": KAFKA,
            "group.id": "pulsetrader-prices",   # required, but nothing is committed
            "enable.auto.commit": False,
            "auto.offset.reset": "latest",
            "isolation.level": "read_uncommitted",
            "fetch.wait.max.ms": 100,
        })
        try:
            topic = consumer.list_topics(TOPIC, timeout=5).topics[TOPIC]
            if topic.error:
                raise KafkaException(topic.error)
            consumer.assign([TopicPartition(TOPIC, p, OFFSET_END) for p in topic.partitions])
        except Exception:
            consumer.close()
            raise
        return consumer

    def _follow(self, consumer: Consumer) -> None:
        decode, latest, sent_at = Decoder(), LatestPrices(), 0.0
        while not self._stop.is_set():
            # Wake up as soon as a trade arrives, or when an update is due.
            due_in = max(0.0, sent_at + MIN_GAP_SECONDS - time.monotonic())
            messages = consumer.consume(1, due_in if latest.changed else 0.5)
            if messages:
                messages += consumer.consume(1000, 0)
            for m in messages:
                if m.error():
                    raise KafkaException(m.error())
                trade = decode(m.value())
                # The normalizer passes on the time the raw trade entered Kafka.
                latest.add(trade["symbol"], trade["timestamp"], trade["price"], m.timestamp()[1])
            if latest.changed and time.monotonic() - sent_at >= MIN_GAP_SECONDS:
                sent_at = time.monotonic()
                self._loop.call_soon_threadsafe(self._send, *latest.take())
