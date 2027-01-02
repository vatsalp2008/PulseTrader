"""Windowing and detection logic, without Kafka or a database."""
import pytest

from pipeline import aggregator as ra
from pipeline.aggregator import Aggregator, is_valid

T0 = 1_700_000_000_000  # a whole 5s boundary


def add_second(agg, second, symbol="AAPL", price=100.0, qty=10, n=300):
    for i in range(n):
        agg.add(symbol, T0 + second * 1000 + i * 1000 // n, price, qty, i % 2 == 0)


def rows(metrics, size):
    return [m for m in metrics if m[2] == size]


def warm_up(agg, seconds=30, **kwargs):
    for s in range(seconds):
        add_second(agg, s, **kwargs)
    _, alerts = agg.flush()
    assert alerts == []
    return seconds


def test_vwap_is_weighted_by_quantity():
    agg = Aggregator()
    agg.add("AAPL", T0, 100.0, 1, True)
    agg.add("AAPL", T0 + 10, 200.0, 3, False)
    metrics, _ = agg.flush(force=True)
    (_, symbol, _, vwap, count, volume, buy_ratio, avg_price), = rows(metrics, "1s")
    assert (symbol, vwap, count, volume, buy_ratio, avg_price) == ("AAPL", 175.0, 2, 4, 0.5, 150.0)


def test_5s_window_is_the_sum_of_its_1s_windows():
    agg = Aggregator()
    for s in range(5):
        add_second(agg, s, price=100.0 + s, qty=s + 1)
    metrics, _ = agg.flush(force=True)
    ones, (five,) = rows(metrics, "1s"), rows(metrics, "5s")
    assert len(ones) == 5
    assert five[4] == sum(m[4] for m in ones)
    assert five[5] == sum(m[5] for m in ones)
    assert five[3] == pytest.approx(sum(m[3] * m[5] for m in ones) / five[5], abs=1e-4)


def test_1m_window_is_written_once_the_minute_is_over():
    agg = Aggregator()
    first = 40                                       # T0 is 20s past a minute
    for s in range(first, first + 62):
        add_second(agg, s, n=10)
    metrics = agg.flush()[0]
    assert rows(metrics, "1m") == []                 # late trades may still come
    add_second(agg, first + 62, n=10)
    metrics += agg.flush()[0]
    (minute,) = rows(metrics, "1m")
    assert (minute[0], minute[4]) == (ra.ts_to_dt(T0 + first * 1000), 600)
    assert sum(m[4] for m in rows(metrics, "5s")) == 600


def test_window_stays_open_until_lateness_has_passed():
    agg = Aggregator()
    add_second(agg, 0)
    agg.add("AAPL", T0 + 2_999, 100.0, 1, True)
    assert agg.flush()[0] == []
    agg.add("AAPL", T0 + 3_000, 100.0, 1, True)
    assert len(rows(agg.flush()[0], "1s")) == 1


def test_late_trade_is_dropped_instead_of_reopening_a_window():
    agg = Aggregator()
    add_second(agg, 0)
    add_second(agg, 4)
    assert len(rows(agg.flush()[0], "1s")) == 1
    agg.add("AAPL", T0 + 500, 100.0, 1, True)
    assert agg.late_dropped == 1
    starts = [m[0] for m in rows(agg.flush(force=True)[0], "1s")]
    assert starts == [ra.ts_to_dt(T0 + 4_000)]


def test_symbol_running_ahead_does_not_close_another_symbols_windows():
    """Partitions catch up at different speeds after a restart."""
    agg = Aggregator()
    for s in range(20):
        add_second(agg, s, symbol="SPY")
    add_second(agg, 0, symbol="AAPL", n=100)
    agg.flush()
    add_second(agg, 0, symbol="AAPL", n=100)
    metrics, _ = agg.flush(force=True)
    aapl = [m for m in rows(metrics, "1s") if m[1] == "AAPL"]
    assert [m[4] for m in aapl] == [200]
    assert agg.late_dropped == 0


def test_silent_symbol_still_gets_its_last_window_written(monkeypatch):
    agg = Aggregator()
    add_second(agg, 0)
    assert agg.flush()[0] == []
    later = ra.time.monotonic() + ra.IDLE_CLOSE_S + 1
    monkeypatch.setattr(ra.time, "monotonic", lambda: later)
    assert {m[2] for m in agg.flush()[0]} == {"1s", "5s"}


@pytest.mark.parametrize("change, kind", [
    ({"price": 103.0}, "PRICE_SPIKE"),
    ({"price": 97.0}, "PRICE_SPIKE"),
    ({"qty": 80}, "VOLUME_SURGE"),
    ({"n": 1800}, "TRADE_VELOCITY"),
])
def test_each_anomaly_raises_only_its_own_alert(change, kind):
    agg = Aggregator()
    s = warm_up(agg)
    add_second(agg, s, **change)
    _, alerts = agg.flush(force=True)
    assert [a[2] for a in alerts] == [kind]


def alert_seconds(alerts, since):
    return [(a[0] - ra.ts_to_dt(T0)).total_seconds() - since for a in alerts]


def test_an_anomaly_alerts_once_until_ten_seconds_pass_without_it():
    agg = Aggregator()
    s = warm_up(agg)
    for offset in (0, 3, 6, 15, 25):
        add_second(agg, s + offset, price=105.0)
    _, alerts = agg.flush(force=True)
    assert alert_seconds(alerts, s) == [0, 25]
    assert agg.detector.suppressed == 3


def test_an_anomaly_that_is_not_over_alerts_again_after_a_minute():
    agg = Aggregator()
    s = warm_up(agg)
    for second in range(120):
        add_second(agg, s + second, price=105.0 if second % 5 == 0 else 100.0)
    _, alerts = agg.flush(force=True)
    assert alert_seconds(alerts, s) == [0, 60]


def test_the_end_of_a_long_anomaly_is_not_an_anomaly():
    agg = Aggregator()
    s = warm_up(agg)
    for second in range(90):
        add_second(agg, s + second, price=105.0 if second < 30 else 100.0)
    _, alerts = agg.flush(force=True)
    assert alert_seconds(alerts, s) == [0]


@pytest.mark.parametrize("trades, surge", [(300, True), (20, False)])
def test_average_size_is_trusted_less_when_there_are_few_trades(trades, surge):
    agg = Aggregator()
    s = warm_up(agg, qty=100)
    add_second(agg, s, qty=180, n=trades)
    _, alerts = agg.flush(force=True)
    assert [a[2] for a in alerts] == ["VOLUME_SURGE"] * surge


def test_lasting_price_change_becomes_the_new_normal():
    agg = Aggregator()
    s = warm_up(agg)
    for extra in range(120):
        add_second(agg, s + extra, price=110.0)
    _, alerts = agg.flush(force=True)
    assert len(alerts) == 1


def test_no_alerts_before_the_baseline_is_ready():
    agg = Aggregator()
    for s in range(5):
        add_second(agg, s)
    add_second(agg, 5, price=150.0)
    assert agg.flush(force=True)[1] == []


@pytest.mark.parametrize("change", [
    {"event_id": ""}, {"symbol": " "}, {"price": 0.0}, {"price": -1.0}, {"price": float("nan")},
    {"price": float("inf")}, {"quantity": 0}, {"quantity": 2**31 - 1}, {"timestamp": 0}, {"timestamp": T0 + 60_000},
])
def test_implausible_trades_are_rejected(change):
    trade = {"event_id": "a", "symbol": "AAPL", "price": 100.0, "quantity": 1, "timestamp": T0}
    assert is_valid(trade, now_ms=T0)
    assert not is_valid(trade | change, now_ms=T0)
