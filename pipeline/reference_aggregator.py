"""Reference aggregator (Python).

Consumes `raw-trades` (Avro), computes 1s, 5s and 1m event-time tumbling-window
metrics per symbol, runs anomaly detection on the 1s windows, and writes both to
TimescaleDB.

This is the DEV / REFERENCE implementation of the stream logic. The Java Flink
jobs (flink_jobs/) are the authoritative production path; this exists to (1)
de-risk and exercise the TimescaleDB write path early, (2) power the dashboard
before Flink is wired in, and (3) serve as a behavioral reference the Flink jobs
are validated against.

Detection scores whole 1s windows, not single trades. At ~1K trades/sec per
symbol, ordinary noise puts some individual trade past 3 sigma every second, so
per-trade scoring alerts continuously. Each window's average price and average
trade size is compared with an EWMA baseline of that symbol's recent windows:

  - a variance floor stops tiny moves in quiet periods from scoring highly
  - anomalous windows are kept out of the baseline so they can't mask the next
    one; if they persist, the baseline is rebuilt at the new level

Note on the velocity rule: the spec's literal ">500 trades/sec" threshold is
miscalibrated for a 10K-events/sec firehose across 8 symbols (per-symbol normal
rate is already ~1-2K/sec). We instead flag a symbol whose 1-second rate exceeds
a multiple of its own rolling baseline (with an absolute floor), robust to total
throughput. This deviation is intentional and documented.
"""
from __future__ import annotations

import math
import os
import signal
import time
from dataclasses import dataclass, field

from confluent_kafka import DeserializingConsumer
from confluent_kafka.error import ConsumeError
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import StringDeserializer

from pipeline.db import TimescaleWriter, ts_to_dt

# --- config ---------------------------------------------------------------
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081")
RAW_TRADES_TOPIC = os.getenv("RAW_TRADES_TOPIC", "raw-trades")
GROUP_ID = os.getenv("AGGREGATOR_GROUP_ID", "pulsetrader-reference-aggregator")
OFFSET_RESET = os.getenv("AGGREGATOR_OFFSET_RESET", "latest")

DETECT_MS = 1_000                                       # detection + "1s" metrics
ROLLUPS = {"5s": 5_000, "1m": 60_000}                   # longer windows, summed from 1s ones
LATENESS_MS = int(os.getenv("LATENESS_MS", "2000"))     # bounded out-of-orderness
IDLE_CLOSE_S = float(os.getenv("IDLE_CLOSE_S", "5.0"))  # close a silent symbol's windows
FLUSH_INTERVAL_S = float(os.getenv("FLUSH_INTERVAL_S", "1.0"))

BASELINE_ALPHA = float(os.getenv("BASELINE_ALPHA", "0.033"))  # ~1 minute of 1s windows
WARMUP_WINDOWS = int(os.getenv("WARMUP_WINDOWS", "20"))
PRICE_Z = float(os.getenv("PRICE_Z", "3.0"))
VOLUME_Z = float(os.getenv("VOLUME_Z", "2.5"))
# Smallest standard deviation used for scoring, as a fraction of the baseline.
PRICE_SD_FLOOR = float(os.getenv("PRICE_SD_FLOOR", "0.0005"))
VOLUME_SD_FLOOR = float(os.getenv("VOLUME_SD_FLOOR", "0.20"))
# A busy symbol can't reach a high multiple: SPY normally gets ~17% of all trades,
# so even a burst that takes nearly everything is only about 5x.
VELOCITY_MULT = float(os.getenv("VELOCITY_MULT", "3.0"))
VELOCITY_FLOOR = int(os.getenv("VELOCITY_FLOOR", "200"))
# After this many anomalous windows in a row, accept the new level as normal.
REBASE_WINDOWS = int(os.getenv("REBASE_WINDOWS", "10"))
SUPPRESS_MS = int(os.getenv("SUPPRESS_MS", "10000"))     # 10s per (symbol, type)

_RUNNING = True


class StreamingStats:
    """EWMA mean + variance for a streaming signed z-score."""

    __slots__ = ("alpha", "n", "mean", "var")

    def __init__(self, alpha: float) -> None:
        self.alpha = alpha
        self.reset()

    def reset(self) -> None:
        self.n = 0
        self.mean = 0.0
        self.var = 0.0

    def z(self, x: float, min_sd: float = 0.0) -> float:
        sd = max(math.sqrt(self.var), min_sd)
        if self.n == 0 or sd <= 0:
            return 0.0
        return (x - self.mean) / sd

    def update(self, x: float) -> None:
        if self.n == 0:
            self.mean = x
            self.var = 0.0
        else:
            d = x - self.mean
            self.mean += self.alpha * d
            self.var = (1 - self.alpha) * (self.var + self.alpha * d * d)
        self.n += 1


class Baseline:
    """Recent normal behaviour of one per-window measurement."""

    def __init__(self, sd_floor: float = 0.0) -> None:
        self.stats = StreamingStats(BASELINE_ALPHA)
        self._sd_floor = sd_floor
        self._anomalous_run = 0

    @property
    def ready(self) -> bool:
        return self.stats.n >= WARMUP_WINDOWS

    @property
    def mean(self) -> float:
        return self.stats.mean

    def z(self, x: float) -> float:
        return self.stats.z(x, min_sd=self._sd_floor * abs(self.stats.mean))

    def observe(self, x: float, anomalous: bool) -> None:
        if not anomalous:
            self._anomalous_run = 0
            self.stats.update(x)
            return
        self._anomalous_run += 1
        if self._anomalous_run >= REBASE_WINDOWS:
            self._anomalous_run = 0
            self.stats.reset()
            self.stats.update(x)


@dataclass(slots=True)
class WindowAcc:
    count: int = 0
    sum_qty: int = 0
    sum_price: float = 0.0
    sum_pq: float = 0.0
    buy_count: int = 0

    def add(self, price: float, qty: int, is_buy: bool) -> None:
        self.count += 1
        self.sum_qty += qty
        self.sum_price += price
        self.sum_pq += price * qty
        if is_buy:
            self.buy_count += 1

    def merge(self, other: WindowAcc) -> None:
        self.count += other.count
        self.sum_qty += other.sum_qty
        self.sum_price += other.sum_price
        self.sum_pq += other.sum_pq
        self.buy_count += other.buy_count

    def metric_row(self, start_ms: int, symbol: str, size: str) -> tuple:
        avg_price = self.sum_price / self.count
        vwap = self.sum_pq / self.sum_qty if self.sum_qty > 0 else avg_price
        return (
            ts_to_dt(start_ms), symbol, size, round(vwap, 4), self.count, self.sum_qty,
            round(self.buy_count / self.count, 4), round(avg_price, 4),
        )


@dataclass
class SymbolState:
    windows: dict[int, WindowAcc] = field(default_factory=dict)   # open 1s windows
    rollups: dict[tuple[str, int], WindowAcc] = field(default_factory=dict)   # open 5s and 1m windows
    max_event_ms: int = 0
    closed_until_ms: int = 0       # every 1s window ending at or before this is final
    last_seen: float = 0.0         # monotonic clock, for idle symbols
    price: Baseline = field(default_factory=lambda: Baseline(PRICE_SD_FLOOR))
    volume: Baseline = field(default_factory=lambda: Baseline(VOLUME_SD_FLOOR))
    velocity: Baseline = field(default_factory=Baseline)
    last_alert: dict[str, int] = field(default_factory=dict)


def is_valid(trade: dict, now_ms: float) -> bool:
    """Same rules as TradeValidator in flink_jobs/."""
    return (
        bool(trade["event_id"].strip()) and bool(trade["symbol"].strip())
        and 0 < trade["price"] <= 1_000_000
        and 0 < trade["quantity"] <= 10_000_000
        # A timestamp from the future would make every trade after it look late.
        and 0 < trade["timestamp"] <= now_ms + 5_000
    )


class Aggregator:
    """Pure windowing + detection: trades in, database rows out.

    Event time is tracked per symbol. Trades are keyed by symbol, so each
    symbol lives in one partition and arrives in order, but partitions are not
    read in step with each other (especially when catching up after a restart).
    A shared clock would close slower symbols' windows too early.
    """

    def __init__(self) -> None:
        self._states: dict[str, SymbolState] = {}
        self.late_dropped = 0
        self.suppressed = 0     # repeat alerts held back by the 10s rule

    def process(self, trade: dict) -> None:
        self.add(
            trade["symbol"], int(trade["timestamp"]), float(trade["price"]),
            int(trade["quantity"]), trade["side"] == "BUY",
        )

    def add(self, symbol: str, ts: int, price: float, qty: int, is_buy: bool) -> None:
        st = self._states.get(symbol)
        if st is None:
            st = self._states[symbol] = SymbolState()
        st.last_seen = time.monotonic()

        start = ts - ts % DETECT_MS
        if start < st.closed_until_ms:
            self.late_dropped += 1     # window already written; same as Flink's default
            return
        if ts > st.max_event_ms:
            st.max_event_ms = ts
        acc = st.windows.get(start)
        if acc is None:
            acc = st.windows[start] = WindowAcc()
        acc.add(price, qty, is_buy)

    def flush(self, force: bool = False) -> tuple[list[tuple], list[tuple]]:
        """Close finished windows. Returns (metric rows, anomaly rows)."""
        metrics: list[tuple] = []
        alerts: list[tuple] = []
        now = time.monotonic()
        for symbol, st in self._states.items():
            quiet = now - st.last_seen
            if force:
                watermark = st.max_event_ms + max(ROLLUPS.values())
            elif quiet > IDLE_CLOSE_S:
                watermark = st.max_event_ms + int(quiet * 1000)   # let time pass without trades
            else:
                watermark = st.max_event_ms - LATENESS_MS
            self._close(symbol, st, watermark, metrics, alerts)
        return metrics, alerts

    def _close(
        self, symbol: str, st: SymbolState, watermark: int,
        metrics: list[tuple], alerts: list[tuple],
    ) -> None:
        for start in sorted(w for w in st.windows if w + DETECT_MS <= watermark):
            acc = st.windows.pop(start)
            metrics.append(acc.metric_row(start, symbol, "1s"))
            alerts.extend(self._detect(symbol, st, start, acc))
            for size, length in ROLLUPS.items():
                st.rollups.setdefault((size, start - start % length), WindowAcc()).merge(acc)
            st.closed_until_ms = start + DETECT_MS
        for size, start in sorted(k for k in st.rollups if k[1] + ROLLUPS[k[0]] <= watermark):
            metrics.append(st.rollups.pop((size, start)).metric_row(start, symbol, size))
            st.closed_until_ms = max(st.closed_until_ms, start + ROLLUPS[size])

    def _detect(self, symbol: str, st: SymbolState, start: int, acc: WindowAcc) -> list[tuple]:
        alerts: list[tuple] = []

        def check(kind: str, severity: str, baseline: Baseline, observed: float,
                  score: float, anomalous: bool, description: str) -> None:
            anomalous = anomalous and baseline.ready
            last = st.last_alert.get(kind)
            if anomalous and (last is None or start - last >= SUPPRESS_MS):
                st.last_alert[kind] = start
                alerts.append((
                    ts_to_dt(start), symbol, kind, severity, round(score, 4),
                    round(observed, 4), round(baseline.mean, 4), description,
                ))
            elif anomalous:
                self.suppressed += 1
            baseline.observe(observed, anomalous)

        # Price spike: two-sided.
        price = acc.sum_price / acc.count
        z = st.price.z(price)
        check("PRICE_SPIKE", "HIGH", st.price, price, z, abs(z) > PRICE_Z,
              f"1s average price {z:+.1f} sigma from its recent mean")

        # Volume surge: unusually large trades. Uses average trade size so that a
        # burst of ordinary trades is reported once, as TRADE_VELOCITY.
        size = acc.sum_qty / acc.count
        z = st.volume.z(size)
        check("VOLUME_SURGE", "MEDIUM", st.volume, size, z, z > VOLUME_Z,
              f"1s average trade size {z:+.1f} sigma from its recent mean")

        # Trade velocity: rate relative to the symbol's own baseline. z_score
        # carries the rate multiple for this alert type.
        rate, usual = acc.count, st.velocity.mean
        multiple = rate / usual if usual > 0 else 0.0
        check("TRADE_VELOCITY", "HIGH", st.velocity, float(rate), multiple,
              rate > max(VELOCITY_FLOOR, VELOCITY_MULT * usual),
              f"{rate:,} trades/s vs about {usual:,.0f}/s normally ({multiple:.1f}x)")
        return alerts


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
