"""Live prices: what is sent, and how the delay is counted."""
import json

from api.prices import LatestPrices, PriceDelays


def test_message_has_every_price_and_covers_each_trade_once():
    latest = LatestPrices()
    latest.add("AAPL", 1000, 10.0, entered_ms=1001)
    latest.add("AAPL", 1000, 11.0, entered_ms=1002)
    latest.add("SPY", 1000, 50.0, entered_ms=1003)
    message, entered = latest.take()
    assert json.loads(message) == {"entered": 1003, "prices": {"AAPL": 11.0, "SPY": 50.0}}
    assert entered == [1001, 1002, 1003]
    assert not latest.changed

    latest.add("SPY", 1050, 51.0, entered_ms=1051)
    message, entered = latest.take()
    assert json.loads(message)["prices"] == {"AAPL": 11.0, "SPY": 51.0}
    assert entered == [1051]


def test_late_and_repeated_trades_do_not_bring_back_an_old_price():
    latest = LatestPrices()
    latest.add("AAPL", 2000, 20.0, entered_ms=2001)
    latest.take()
    latest.add("AAPL", 1500, 15.0, entered_ms=2100)
    assert not latest.changed
    assert latest.prices == {"AAPL": 20.0}


def test_delay_counts_trades_rather_than_updates():
    delays = PriceDelays()
    for update in range(98):
        delays.observe([update * 1000 - 10], now=float(update))
    delays.observe([98_000 - 400] * 100, now=98.0)       # one update, held up, with many trades in it
    got = delays.summary(now=98.0)
    assert (got.p50_ms, got.p99_ms, got.trades) == (400, 400, 198)


def test_delay_forgets_old_trades():
    delays = PriceDelays()
    delays.observe([0], now=1.0)
    delays.observe([1_000_000 - 20], now=1000.0)
    assert delays.summary(now=1000.0).p99_ms == 20
    assert delays.summary(now=9999.0) is None
    assert delays.total.total() == 2       # Prometheus wants totals that never go down
