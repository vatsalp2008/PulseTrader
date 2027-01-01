"""The simulator's pacing. The market model is covered by test_detector_quality."""
import pytest

from simulator import market_simulator
from simulator.market_simulator import Pacer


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
