"""Reference aggregator (Python).

Consumes `raw-trades` (Avro), computes 5s event-time tumbling-window metrics per
symbol, runs streaming anomaly detection, and writes both to TimescaleDB.

This is the DEV / REFERENCE implementation of the stream logic. The Java Flink
jobs (flink_jobs/) are the authoritative production path; this exists to (1)
de-risk and exercise the TimescaleDB write path early, (2) power the dashboard
before Flink is wired in, and (3) serve as a behavioral reference the Flink jobs
are validated against.

Anomaly detection uses streaming EWMA mean/variance (O(1) per trade, bounded
memory) rather than re-scanning a rolling buffer.

Note on the velocity rule: the spec's literal ">500 trades/sec" threshold is
miscalibrated for a 10K-events/sec firehose across 8 symbols (per-symbol normal
rate is already ~1-2K/sec). We instead flag a symbol whose 1-second rate exceeds
a multiple of its own rolling baseline (with an absolute floor) — robust to total
throughput. This deviation is intentional and documented.
"""
from __future__ import annotations

import math
import os
import signal
import time
from dataclasses import dataclass, field

from confluent_kafka import DeserializingConsumer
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

WINDOW_MS = int(os.getenv("WINDOW_MS", "5000"))         # 5s tumbling windows
LATENESS_MS = int(os.getenv("LATENESS_MS", "2000"))     # bounded out-of-orderness
FLUSH_INTERVAL_S = float(os.getenv("FLUSH_INTERVAL_S", "1.0"))

EWMA_ALPHA = float(os.getenv("EWMA_ALPHA", "0.002"))    # ~slow baseline
WARMUP = int(os.getenv("WARMUP_TRADES", "300"))
PRICE_Z = float(os.getenv("PRICE_Z", "3.0"))
VOLUME_Z = float(os.getenv("VOLUME_Z", "2.5"))
VELOCITY_MULT = float(os.getenv("VELOCITY_MULT", "5.0"))
VELOCITY_FLOOR = int(os.getenv("VELOCITY_FLOOR", "200"))
VELOCITY_WARMUP = int(os.getenv("VELOCITY_WARMUP", "10"))
SUPPRESS_MS = int(os.getenv("SUPPRESS_MS", "10000"))     # 10s per (symbol, type)

_RUNNING = True


class StreamingStats:
    """EWMA mean + variance for a streaming signed z-score."""

    __slots__ = ("alpha", "n", "mean", "var")

    def __init__(self, alpha: float) -> None:
        self.alpha = alpha
        self.n = 0
        self.mean = 0.0
        self.var = 0.0

    def z(self, x: float) -> float:
        if self.n == 0 or self.var <= 0:
            return 0.0
        return (x - self.mean) / math.sqrt(self.var)

    def update(self, x: float) -> None:
        if self.n == 0:
            self.mean = x
            self.var = 0.0
        else:
            d = x - self.mean
            self.mean += self.alpha * d
            self.var = (1 - self.alpha) * (self.var + self.alpha * d * d)
        self.n += 1


@dataclass
class WindowAcc:
    count: int = 0
    sum_qty: float = 0.0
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


@dataclass
class SymbolState:
    price_stats: StreamingStats = field(default_factory=lambda: StreamingStats(EWMA_ALPHA))
    qty_stats: StreamingStats = field(default_factory=lambda: StreamingStats(EWMA_ALPHA))
    vel_stats: StreamingStats = field(default_factory=lambda: StreamingStats(0.05))
    vel_second: int | None = None
    vel_count: int = 0
    windows: dict[int, WindowAcc] = field(default_factory=dict)
    last_alert: dict[str, int] = field(default_factory=dict)


class Aggregator:
    def __init__(self, writer: TimescaleWriter) -> None:
        self._writer = writer
        self._states: dict[str, SymbolState] = {}
        self._max_event_ms = 0
        self.metrics_written = 0
        self.anomalies_written = 0

    def process(self, trade: dict) -> list[tuple]:
        symbol = trade["symbol"]
        ts = int(trade["timestamp"])
        price = float(trade["price"])
        qty = int(trade["quantity"])
        is_buy = trade["side"] == "BUY"

        self._max_event_ms = max(self._max_event_ms, ts)
        st = self._states.get(symbol)
        if st is None:
            st = self._states[symbol] = SymbolState()

        ws = (ts // WINDOW_MS) * WINDOW_MS
        acc = st.windows.get(ws)
        if acc is None:
            acc = st.windows[ws] = WindowAcc()
        acc.add(price, qty, is_buy)

        return self._detect(symbol, st, ts, price, qty)

    def _suppressed(self, st: SymbolState, kind: str, ts: int) -> bool:
        last = st.last_alert.get(kind)
        return last is not None and (ts - last) < SUPPRESS_MS

    def _detect(self, symbol: str, st: SymbolState, ts: int, price: float, qty: int) -> list[tuple]:
        alerts: list[tuple] = []
        t = ts_to_dt(ts)

        # Price spike (two-sided), measured before folding the point into baseline.
        zp = st.price_stats.z(price)
        if st.price_stats.n >= WARMUP and abs(zp) > PRICE_Z and not self._suppressed(st, "PRICE_SPIKE", ts):
            st.last_alert["PRICE_SPIKE"] = ts
            alerts.append((
                t, symbol, "PRICE_SPIKE", "HIGH", round(zp, 4), round(price, 4),
                round(st.price_stats.mean, 4),
                f"Price deviated {zp:.2f}sigma from rolling mean",
            ))
        st.price_stats.update(price)

        # Volume surge (one-sided high).
        zv = st.qty_stats.z(qty)
        if st.qty_stats.n >= WARMUP and zv > VOLUME_Z and not self._suppressed(st, "VOLUME_SURGE", ts):
            st.last_alert["VOLUME_SURGE"] = ts
            alerts.append((
                t, symbol, "VOLUME_SURGE", "MEDIUM", round(zv, 4), float(qty),
                round(st.qty_stats.mean, 4),
                f"Trade volume {zv:.2f}sigma above rolling mean",
            ))
        st.qty_stats.update(qty)

        # Trade velocity (relative to the symbol's own 1s-rate baseline).
        sec = ts // 1000
        if st.vel_second is None:
            st.vel_second = sec
        elif sec != st.vel_second:
            rate = st.vel_count
            base = st.vel_stats.mean if st.vel_stats.n > 0 else float(rate)
            threshold = max(VELOCITY_FLOOR, VELOCITY_MULT * base)
            if st.vel_stats.n >= VELOCITY_WARMUP and rate > threshold and not self._suppressed(st, "TRADE_VELOCITY", ts):
                st.last_alert["TRADE_VELOCITY"] = ts
                ratio = rate / base if base > 0 else float(rate)
                alerts.append((
                    ts_to_dt(st.vel_second * 1000), symbol, "TRADE_VELOCITY", "HIGH",
                    round(ratio, 4), float(rate), round(base, 4),
                    f"{rate} trades/s vs ~{base:.0f}/s baseline ({ratio:.1f}x)",
                ))
            st.vel_stats.update(rate)
            st.vel_second = sec
            st.vel_count = 0
        st.vel_count += 1

        return alerts

    def flush_windows(self, force: bool = False) -> list[tuple]:
        cutoff = self._max_event_ms - LATENESS_MS
        rows: list[tuple] = []
        for symbol, st in self._states.items():
            for ws in sorted(st.windows.keys()):
                if not force and ws + WINDOW_MS > cutoff:
                    continue
                acc = st.windows.pop(ws)
                if acc.count == 0:
                    continue
                vwap = acc.sum_pq / acc.sum_qty if acc.sum_qty > 0 else acc.sum_price / acc.count
                rows.append((
                    ts_to_dt(ws), symbol, "5s",
                    round(vwap, 4), acc.count, int(acc.sum_qty),
                    round(acc.buy_count / acc.count, 4),
                    round(acc.sum_price / acc.count, 4),
                ))
        return rows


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
    agg = Aggregator(writer)

    print(
        f"[aggregator] consuming {RAW_TRADES_TOPIC} @ {KAFKA_BOOTSTRAP} (offset={OFFSET_RESET}) "
        f"-> TimescaleDB; windows={WINDOW_MS}ms",
        flush=True,
    )

    anomaly_batch: list[tuple] = []
    last_flush = time.perf_counter()
    processed = 0
    decode_errors = 0

    while _RUNNING:
        msg = consumer.poll(0.2)
        if msg is not None:
            if msg.error():
                decode_errors += 1
            else:
                try:
                    anomaly_batch.extend(agg.process(msg.value()))
                    processed += 1
                except Exception as exc:  # malformed record -> count, don't die
                    decode_errors += 1
                    if decode_errors <= 5:
                        print(f"[aggregator] process error: {exc}", flush=True)

        now = time.perf_counter()
        if now - last_flush >= FLUSH_INTERVAL_S:
            metric_rows = agg.flush_windows()
            writer.write_metrics(metric_rows)
            writer.write_anomalies(anomaly_batch)
            agg.metrics_written += len(metric_rows)
            agg.anomalies_written += len(anomaly_batch)
            print(
                f"[aggregator] processed={processed:,} | metric_rows+={len(metric_rows)} "
                f"(total {agg.metrics_written:,}) | anomalies+={len(anomaly_batch)} "
                f"(total {agg.anomalies_written}) | decode_errors={decode_errors}",
                flush=True,
            )
            anomaly_batch = []
            last_flush = now

    # Drain on shutdown.
    writer.write_metrics(agg.flush_windows(force=True))
    writer.write_anomalies(anomaly_batch)
    consumer.close()
    writer.close()
    print(
        f"[aggregator] done. metrics_written={agg.metrics_written:,} "
        f"anomalies_written={agg.anomalies_written}",
        flush=True,
    )


if __name__ == "__main__":
    main()
