"""The shared golden data must match the Python detector.

flink_jobs' DetectorGoldenTest checks the Java detector against the same files,
so together these keep the two implementations identical. If this fails after an
intended detector change, run `make golden` and update the Java side to match.
"""
import csv

import pytest

from pipeline.aggregator import alert_row
from pipeline.backtest import History, detect
from pipeline.detector import DetectorSettings
from pipeline.export_golden import GOLDEN_DIR


def read(name):
    with open(GOLDEN_DIR / name, newline="") as f:
        return list(csv.DictReader(f))


def test_detector_reproduces_golden_alerts():
    windows = [
        (w["symbol"], int(w["start_ms"]), int(w["count"]), int(w["sum_qty"]), float(w["sum_price"]))
        for w in read("windows.csv")
    ]
    got = [(a.symbol, a.start_ms, *alert_row(a)[2:])
           for a in detect(History(windows, [], minutes=10), DetectorSettings())]

    want = read("alerts.csv")
    assert len(got) == len(want) > 50
    for g, w in zip(got, want):
        assert g[:4] == (w["symbol"], int(w["start_ms"]), w["kind"], w["severity"])
        assert g[4:7] == pytest.approx([float(w[k]) for k in ("z_score", "observed", "baseline")], abs=2e-4)
        assert g[7] == w["description"]
    assert {w["kind"] for w in want} == {"PRICE_SPIKE", "VOLUME_SURGE", "TRADE_VELOCITY"}
