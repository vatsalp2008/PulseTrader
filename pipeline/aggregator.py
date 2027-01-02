"""Windowed metrics and anomaly detection: trades in, database rows out. No I/O.

The Flink jobs (flink_jobs/) are the production version of this. It runs here in
reference_aggregator.py, which can replace them, and in api/replay_worker.py.
"""
from __future__ import annotations

import os
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timezone

from pipeline.detector import Alert, Detector, DetectorState

WINDOW_MS = 1_000                                       # "1s" metrics, and what the detector scores
ROLLUPS = {"5s": 5_000, "1m": 60_000}                   # longer windows, summed from 1s ones
LATENESS_MS = int(os.getenv("LATENESS_MS", "2000"))     # bounded out-of-orderness
IDLE_CLOSE_S = float(os.getenv("IDLE_CLOSE_S", "5.0"))  # close a silent symbol's windows


def ts_to_dt(epoch_ms: int) -> datetime:
    return datetime.fromtimestamp(epoch_ms / 1000.0, tz=timezone.utc)


def is_valid(trade: dict, now_ms: float) -> bool:
    """Same rules as TradeValidator in flink_jobs/."""
    return (
        bool(trade["event_id"].strip()) and bool(trade["symbol"].strip())
        and 0 < trade["price"] <= 1_000_000
        and 0 < trade["quantity"] <= 10_000_000
        # A timestamp from the future would make every trade after it look late.
        and 0 < trade["timestamp"] <= now_ms + 5_000
    )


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


def alert_row(alert: Alert) -> tuple:
    return (
        ts_to_dt(alert.start_ms), alert.symbol, alert.kind, alert.severity, round(alert.score, 4),
        round(alert.observed, 4), round(alert.baseline, 4), alert.description,
    )


@dataclass
class SymbolState:
    windows: dict[int, WindowAcc] = field(default_factory=dict)   # open 1s windows
    rollups: dict[tuple[str, int], WindowAcc] = field(default_factory=dict)   # open 5s and 1m windows
    max_event_ms: int = 0
    closed_until_ms: int = 0       # every 1s window ending at or before this is final
    last_seen: float = 0.0         # by the aggregator's clock, for idle symbols
    detector: DetectorState = field(default_factory=DetectorState)


class Aggregator:
    """Event time is tracked per symbol. Trades are keyed by symbol, so each
    symbol lives in one partition and arrives in order, but partitions are not
    read in step with each other (especially when catching up after a restart).
    A shared clock would close slower symbols' windows too early.
    """

    def __init__(
        self, detector: Detector | None = None, clock: Callable[[], float] = time.monotonic,
    ) -> None:
        """`clock` is in seconds. A replay passes its own, which runs at the replay's speed."""
        self.detector = detector or Detector()
        self._clock = clock
        self._states: dict[str, SymbolState] = {}
        self.late_dropped = 0

    def prepare(self, symbol: str, start: int, count: int, sum_qty: int, sum_price: float) -> None:
        """Show the detector a 1s window from before the first trade, so it knows what is normal."""
        state = self._states.setdefault(symbol, SymbolState(last_seen=self._clock()))
        self.detector.inspect(symbol, start, count, sum_qty, sum_price, state.detector)

    def process(self, trade: dict) -> None:
        self.add(
            trade["symbol"], int(trade["timestamp"]), float(trade["price"]),
            int(trade["quantity"]), trade["side"] == "BUY",
        )

    def add(self, symbol: str, ts: int, price: float, qty: int, is_buy: bool) -> None:
        st = self._states.get(symbol)
        if st is None:
            st = self._states[symbol] = SymbolState()
        st.last_seen = self._clock()

        start = ts - ts % WINDOW_MS
        if start < st.closed_until_ms:
            self.late_dropped += 1     # window already written; same as the Flink detector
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
        now = self._clock()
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
        for start in sorted(w for w in st.windows if w + WINDOW_MS <= watermark):
            acc = st.windows.pop(start)
            metrics.append(acc.metric_row(start, symbol, "1s"))
            alerts += map(alert_row, self.detector.inspect(
                symbol, start, acc.count, acc.sum_qty, acc.sum_price, st.detector))
            for size, length in ROLLUPS.items():
                st.rollups.setdefault((size, start - start % length), WindowAcc()).merge(acc)
            st.closed_until_ms = start + WINDOW_MS
        for size, start in sorted(k for k in st.rollups if k[1] + ROLLUPS[k[0]] <= watermark):
            metrics.append(st.rollups.pop((size, start)).metric_row(start, symbol, size))
            st.closed_until_ms = max(st.closed_until_ms, start + ROLLUPS[size])
