"""The simulator's pacing. The market model is covered by test_detector_quality."""
import numpy as np
import pytest

from simulator import market_simulator
from simulator.market_simulator import LateTrades, Pacer


class FakeClock:
    """Sleeps always take 1ms too long, as real ones do."""

    now = 0.0

    def perf_counter(self):
        return self.now

    def sleep(self, seconds):
        assert seconds > 0
        self.now += seconds + 0.001


@pytest.fixture
def clock(monkeypatch):
    clock = FakeClock()
    monkeypatch.setattr(market_simulator, "time", clock)
    return clock


def test_late_sleeps_do_not_add_up(clock):
    pacer = Pacer(0.05)
    for _ in range(200):
        clock.now += 0.02      # work
        pacer.wait()
    assert clock.now == pytest.approx(10.0, abs=0.002)


def test_short_delay_is_made_up_but_a_long_stall_is_not(clock):
    pacer = Pacer(0.05)
    clock.now += 0.5           # 10 beats: made up
    beats = 0
    while clock.now < 1.0:
        pacer.wait()
        beats += 1
    assert beats == pytest.approx(20, abs=1)

    clock.now += 60
    start, beats = clock.now, 0
    while clock.now < start + 1.0:
        pacer.wait()
        beats += 1
    assert beats == pytest.approx(20, abs=1)


def test_late_trades_are_all_sent_within_the_limit():
    late = LateTrades(np.random.default_rng(1), share=0.1, max_delay_ms=1500)
    trades = [{"timestamp": ms} for ms in range(0, 10_000, 2)]
    sent_at = {}
    for trade in trades:
        now = trade["timestamp"]
        if not late.hold(trade):
            sent_at[now] = now
        for held in late.due(now):
            sent_at[held["timestamp"]] = now
    for held in late.due(float("inf")):
        sent_at[held["timestamp"]] = held["timestamp"]
    assert len(sent_at) == len(trades)
    delays = [sent - traded for traded, sent in sent_at.items() if sent > traded]
    assert len(delays) == pytest.approx(500, rel=0.3)
    assert 1000 < max(delays) <= 1502


def test_no_trades_are_late_by_default():
    assert not LateTrades(np.random.default_rng(1), share=0, max_delay_ms=1500).hold({"timestamp": 1})
