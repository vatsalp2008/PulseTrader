"""The detector must find anomalies the simulator injects, without crying wolf.

`make detector-eval` runs the same measurement over a much longer period.
"""
from pipeline.evaluate_detector import run


def test_detector_finds_injected_anomalies_with_few_false_alerts():
    result = run(seed=101, seconds=600)
    assert result.injected.total() >= 15
    assert result.recall >= 0.9, result.missed
    assert result.false_per_minute < 1.0, result.false_alerts
