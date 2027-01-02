"""Write the shared detector test data used by both the Python and Java tests.

Runs the simulator's market model through the Python detector and saves every 1s
window plus the alerts it produced. The Java detector (flink_jobs/) must produce
the same alerts from the same windows.

Re-run after changing the detector, then run both test suites:

    make golden
"""
from __future__ import annotations

import csv
from pathlib import Path

from pipeline.aggregator import alert_row
from pipeline.backtest import START_MS, History, Window, detect, simulate
from pipeline.detector import DetectorSettings

GOLDEN_DIR = Path(__file__).resolve().parent.parent / "flink_jobs/src/test/resources/golden"
SEED = 7
SECONDS = 600
MEAN_INTERVAL_S = 8.0     # frequent anomalies, so suppression and overlaps are covered

WINDOW_FIELDS = ["symbol", "start_ms", "count", "sum_qty", "sum_price"]
ALERT_FIELDS = ["symbol", "start_ms", "kind", "severity", "z_score", "observed", "baseline", "description"]


def with_rare_cases(window: Window) -> Window:
    """Adds what the simulator never does: a price that moves for good, and an
    anomaly that keeps coming back before it is over."""
    symbol, start, count, quantity, price_sum = window
    second = (start - START_MS) // 1000
    if symbol == "QQQ" and second >= 300:
        price_sum *= 1.2
    if symbol == "GOOGL" and second >= 300 and second % 5 == 0:
        quantity *= 8
    # Prices are in cents, so two decimals lose nothing.
    return symbol, start, count, quantity, round(price_sum, 2)


def main() -> None:
    windows = [with_rare_cases(w) for w in simulate(SEED, SECONDS, MEAN_INTERVAL_S).windows]
    alerts = detect(History(windows, [], SECONDS / 60), DetectorSettings())
    GOLDEN_DIR.mkdir(parents=True, exist_ok=True)
    for name, fields, rows in (
        ("windows.csv", WINDOW_FIELDS, [(*w[:4], f"{w[4]:.2f}") for w in windows]),
        ("alerts.csv", ALERT_FIELDS, [(a.symbol, a.start_ms, *alert_row(a)[2:]) for a in alerts]),
    ):
        with open(GOLDEN_DIR / name, "w", newline="") as f:
            writer = csv.writer(f, lineterminator="\n")
            writer.writerow(fields)
            writer.writerows(rows)
        print(f"{name}: {len(rows)} rows")


if __name__ == "__main__":
    main()
