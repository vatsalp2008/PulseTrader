"""REST endpoints and their SQL, against the real TimescaleDB.

Temporary tables shadow the real ones for this connection only, so these tests
never read or write pipeline data. Skipped when the database isn't running
(`make up` starts it), except on GitHub, where that is a failure.
"""
import os
from datetime import datetime, timedelta, timezone

import asyncpg
import httpx
import pytest

from api import db
from api.health import DelayTracker, HealthMonitor
from api.live import Channel
from api.main import app, get_db
from api.prices import PriceDelays


@pytest.fixture
async def conn():
    try:
        conn = await asyncpg.connect(
            host="localhost", port=15432, user="pulsetrader", password="pulsetrader",
            database="pulsetrader", timeout=3,
        )
    except (OSError, asyncpg.PostgresError, TimeoutError):
        if os.getenv("CI"):
            raise
        pytest.skip("TimescaleDB is not running")
    for table in ("trade_metrics", "anomaly_events"):
        await conn.execute(f"CREATE TEMP TABLE {table} (LIKE public.{table})")
    yield conn
    await conn.close()


@pytest.fixture
async def client(conn):
    app.dependency_overrides[get_db] = lambda: conn
    app.state.metrics, app.state.anomalies = Channel(), Channel()
    app.state.monitor = HealthMonitor(DelayTracker(), PriceDelays())
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        yield client
    app.dependency_overrides.clear()


def ago(seconds):
    return datetime.now(timezone.utc) - timedelta(seconds=seconds)


async def add_metric(conn, seconds_ago, symbol="AAPL", size="1s", price=100.0, count=50):
    await conn.execute(
        "INSERT INTO trade_metrics VALUES ($1, $2, $3, $4, $5, 1000, 0.5, $4)",
        ago(seconds_ago), symbol, size, price, count,
    )


async def add_anomaly(conn, seconds_ago, symbol="AAPL", kind="PRICE_SPIKE"):
    await conn.execute(
        "INSERT INTO anomaly_events VALUES ($1, $2, $3, 'HIGH', 5.5, 105, 100, 'test')",
        ago(seconds_ago), symbol, kind,
    )


async def test_symbols_reports_last_and_reference_price(client, conn):
    await add_metric(conn, 7200, price=1)          # outside the hour
    await add_metric(conn, 1800, price=100)
    await add_metric(conn, 5, price=110)
    await add_metric(conn, 3, size="5s", price=999)  # wrong window size
    (aapl,) = (await client.get("/api/symbols")).json()
    assert (aapl["reference_price"], aapl["last_price"]) == (100, 110)


async def test_metrics_picks_window_size_and_lookback_from_range(client, conn):
    await add_metric(conn, 200, price=3)
    await add_metric(conn, 30, price=2)
    await add_metric(conn, 1800, size="5s", price=5)
    await add_metric(conn, 30, symbol="SPY", price=9)

    async def prices(**params):
        return [m["vwap"] for m in (await client.get("/api/metrics", params=params)).json()]

    assert await prices(symbol="AAPL", window="1m") == [2]
    assert await prices(symbol="AAPL", window="5m") == [3, 2]
    assert await prices(symbol="AAPL", window="1h") == [5]
    assert sorted(await prices(window="1m")) == [2, 9]


async def test_volume_returns_one_minute_windows_only(client, conn):
    await add_metric(conn, 7200, size="1m", count=1)
    await add_metric(conn, 120, size="1m", count=3)
    await add_metric(conn, 180, size="1m", count=2)
    await add_metric(conn, 120, size="5s", count=9)
    got = (await client.get("/api/volume", params={"since": "30m"})).json()
    assert [m["trade_count"] for m in got] == [2, 3]


async def test_live_feed_reads_a_minute_window_by_when_it_ended(conn):
    """It starts long before the overlap, but has only just been written."""
    await add_metric(conn, 63, size="1m", count=1)
    await add_metric(conn, 63, size="1s", count=2)
    await add_metric(conn, 4, size="1s", count=3)
    assert [m.trade_count for m in await db.metrics_since(conn, ago(34))] == [1, 3]


async def test_anomalies_are_newest_first_and_filtered(client, conn):
    await add_anomaly(conn, 7200)
    await add_anomaly(conn, 60, kind="VOLUME_SURGE")
    await add_anomaly(conn, 5)
    await add_anomaly(conn, 5, symbol="SPY")
    got = (await client.get("/api/anomalies", params={"since": "1h", "symbol": "AAPL"})).json()
    assert [a["alert_type"] for a in got] == ["PRICE_SPIKE", "VOLUME_SURGE"]


@pytest.mark.parametrize("path", [
    "/api/metrics?window=2d",
    "/api/metrics?symbol=AAPL';DROP TABLE x",
    "/api/anomalies?since=banana",
    "/api/anomalies?since=0m",
    "/api/anomalies?since=48h",
    "/api/anomalies?limit=0",
    "/api/volume?since=48h",
])
async def test_bad_parameters_are_rejected(client, path):
    assert (await client.get(path)).status_code == 422


async def test_health_reports_no_data_then_ok_then_stale(client, conn):
    async def health():
        return (await client.get("/api/health")).json()

    assert (await health())["status"] == "no_data"
    assert (await health())["pipeline"] is None    # before the first report
    await add_metric(conn, 60, count=100)
    stale = await health()
    assert (stale["status"], stale["trades_per_second"]) == ("stale", 0)
    for s in range(2, 13):
        await add_metric(conn, s, count=100)
    ok = await health()
    assert (ok["status"], ok["trades_per_second"]) == ("ok", 100)
