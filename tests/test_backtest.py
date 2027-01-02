"""The backtest's own arithmetic: its windows, and how alerts are matched to anomalies."""
import numpy as np
import pytest

from pipeline.aggregator import Aggregator
from pipeline.backtest import START_MS, History, RecordingInjector, score, simulate
from pipeline.detector import PRICE_SPIKE, VOLUME_SURGE, Alert, DetectorSettings
from simulator import config
from simulator.anomaly_injector import Episode
from simulator.market_simulator import TradeGenerator

T0 = START_MS


def alert(second, kind=PRICE_SPIKE, symbol="AAPL"):
    return Alert(T0 + second * 1000, symbol, kind, "HIGH", 5.0, 1.0, 1.0, "")


def episode(start, end, kind=PRICE_SPIKE, symbol="AAPL"):
    return Episode(kind, symbol, T0 + int(start * 1000), T0 + int(end * 1000))


def quiet(seconds, symbol="AAPL"):
    return [(symbol, T0 + s * 1000, 300, 3000, 30_000.0) for s in range(seconds)]


def test_simulated_windows_match_the_aggregators():
    """simulate() adds up whole batches; the pipeline adds up single trades."""
    seconds, seed = 8, 5
    rng = np.random.default_rng(seed)
    injector = RecordingInjector(symbols=config.SYMBOLS, rng=rng, mean_interval_seconds=30.0,
                                 batches_per_second=config.BATCHES_PER_SECOND, long_share=config.LONG_ANOMALY_SHARE)
    generator, aggregator = TradeGenerator(rng, injector), Aggregator()
    for i in range(seconds * config.BATCHES_PER_SECOND):
        now = T0 + i * 1000 // config.BATCHES_PER_SECOND
        for b in generator.next_batch(now):
            for price, quantity, is_buy in zip(b.prices.tolist(), b.quantities.tolist(), b.is_buy.tolist()):
                aggregator.add(b.symbol, now, price, quantity, is_buy)
    rows = [m for m in aggregator.flush(force=True)[0] if m[2] == "1s"]
    stored = {(m[1], round(m[0].timestamp() * 1000)): (m[4], m[5], m[7]) for m in rows}
    simulated = {(s, start): (n, q, p / n) for s, start, n, q, p in simulate(seed, seconds).windows}
    assert stored.keys() == simulated.keys()
    for key, (count, quantity, price) in simulated.items():
        assert stored[key] == (count, quantity, pytest.approx(price, abs=1e-4))


def test_alerts_are_matched_by_symbol_kind_and_time():
    history = History(quiet(100), [episode(40.3, 42.1), episode(60, 61), episode(80, 81, VOLUME_SURGE)], minutes=2)
    result = score(history, DetectorSettings(), shown=[
        alert(40),                          # its window holds the start of the first
        alert(42),
        alert(43),                          # after the first
        alert(60, symbol="SPY"),
        alert(80),                          # the wrong kind
    ])
    assert (result.total.injected, result.total.caught, result.total.shown) == (3, 1, 2)
    assert result.false_alerts.total() == 3
    assert result.false_per_minute == 1.5
    assert len(result.missed) == 2


def test_nothing_in_an_ignored_period_is_scored():
    history = History(quiet(100), [episode(10, 11), episode(50, 51)], 1, ignored=[(0, T0 + 20_000)])
    result = score(history, DetectorSettings(), shown=[alert(10), alert(15), alert(50)])
    assert (result.total.injected, result.total.caught, result.false_alerts.total()) == (1, 1, 0)


def test_repeats_are_counted_as_if_every_anomalous_second_alerted():
    windows = quiet(100)
    for s in range(60, 72):
        windows[s] = ("AAPL", T0 + s * 1000, 300, 3000, 31_500.0)
    result = score(History(windows, [episode(60, 71.9)], minutes=2), DetectorSettings())
    group = result.lengths["over 5 s"]
    assert (group.repeated, group.shown, group.caught) == (12, 1, 1)
