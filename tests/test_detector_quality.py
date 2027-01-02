"""The detector must find anomalies the simulator injects, without crying wolf.

`make backtest` runs the same measurement over a much longer period.
"""
from pipeline.backtest import Score, score, simulate
from pipeline.detector import DetectorSettings


def test_detector_finds_injected_anomalies_with_few_false_alerts():
    result = Score()
    for seed in (201, 202, 203):
        result += score(simulate(seed, seconds=600), DetectorSettings())
    total = result.total
    assert total.injected >= 40
    assert result.recall >= 0.9, result.missed
    assert result.false_per_minute < 0.5, result.false_alerts
    assert total.shown <= total.caught * 1.1       # one alert each, however long they last
