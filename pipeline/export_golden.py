"""Write the shared detector test data used by both the Python and Java tests.

Runs the simulator's market model through the reference detector and saves every
1s window plus the alerts it produced. The Java detector (flink_jobs/) must
produce the same alerts from the same windows.

Re-run after changing the detector, then run both test suites:

    make golden
"""
from __future__ import annotations

import csv
from pathlib import Path

import numpy as np

from pipeline.evaluate_detector import START_MS, RecordingInjector
from pipeline.reference_aggregator import Aggregator
from simulator import config
from simulator.market_simulator import TradeGenerator

GOLDEN_DIR = Path(__file__).resolve().parent.parent / "flink_jobs/src/test/resources/golden"
SEED = 7
SECONDS = 600
MEAN_INTERVAL_S = 8.0     # frequent anomalies, so suppression and overlaps are covered

WINDOW_FIELDS = ["symbol", "start_ms", "count", "sum_qty", "sum_price"]
ALERT_FIELDS = ["symbol", "start_ms", "kind", "severity", "z_score", "observed", "baseline", "description"]


class RecordingAggregator(Aggregator):
    def __init__(self) -> None:
        super().__init__()
        self.windows: list[tuple] = []
        self.alerts: list[tuple] = []

    def _detect(self, symbol, st, start, acc):
        # Prices are in cents, so the sum is exact at two decimals.
        self.windows.append((symbol, start, acc.count, acc.sum_qty, f"{acc.sum_price:.2f}"))
        alerts = super()._detect(symbol, st, start, acc)
        self.alerts += [(symbol, start, *a[2:]) for a in alerts]
        return alerts


def main() -> None:
    rng = np.random.default_rng(SEED)
    injector = RecordingInjector(
        symbols=config.SYMBOLS, rng=rng, mean_interval_seconds=MEAN_INTERVAL_S,
        batches_per_second=config.BATCHES_PER_SECOND,
    )
    generator = TradeGenerator(rng, injector)
    agg = RecordingAggregator()
    step_ms = 1000 // config.BATCHES_PER_SECOND
    for i in range(SECONDS * config.BATCHES_PER_SECOND):
        now_ms = START_MS + i * step_ms
        for b in generator.next_batch(now_ms):
            for price, qty, is_buy in zip(b.prices.tolist(), b.quantities.tolist(), b.is_buy.tolist()):
                agg.add(b.symbol, now_ms, price, qty, is_buy)
        if i % config.BATCHES_PER_SECOND == 0:
            agg.flush()
    agg.flush(force=True)

    GOLDEN_DIR.mkdir(parents=True, exist_ok=True)
    for name, fields, rows in (
        ("windows.csv", WINDOW_FIELDS, agg.windows), ("alerts.csv", ALERT_FIELDS, agg.alerts),
    ):
        with open(GOLDEN_DIR / name, "w", newline="") as f:
            writer = csv.writer(f, lineterminator="\n")
            writer.writerow(fields)
            writer.writerows(rows)
        print(f"{name}: {len(rows)} rows")


if __name__ == "__main__":
    main()
