"""Time the dashboard's queries, and what they would cost with simpler designs.

    make bench-queries

Builds a separate database, measures, and deletes it. The live one is not touched.

  1. 24 hours of made-up metrics at the live rate (8 symbols, every 1s, 5s and 1m
     window): the same 24-hour chart with and without TimescaleDB.
  2. Up to an hour of single trades, 10,000 a second: the dashboard's 1-hour chart
     without the stream processing, adding the trades up on request. Needs about
     2 GB of disk while it runs, and stops early if that would leave less than 4.
"""
from __future__ import annotations

import asyncio
import shutil
import statistics
import time
from datetime import timedelta
from pathlib import Path

import asyncpg

from api import db
from simulator.config import SYMBOLS

NAME = "pulsetrader_bench"
SERVER = {"host": "localhost", "port": 15432, "user": "pulsetrader", "password": "pulsetrader"}
SCHEMA = Path(__file__).resolve().parent.parent / "infra" / "timescaledb" / "init.sql"
RUNS = 50

# The same 24h chart (one symbol, 5-minute points) from three places.
CHART = """
    SELECT {bucket} AS bucket, avg(vwap), sum(volume), sum(trade_count) FROM {table}
    WHERE symbol = $1 AND window_size = '5s' AND time > now() - INTERVAL '24 hours'
    GROUP BY 1 ORDER BY 1
"""
ROLLUP = """
    SELECT bucket, avg_vwap, total_volume, trade_count FROM trade_metrics_5m
    WHERE symbol = $1 AND bucket > now() - INTERVAL '24 hours' ORDER BY bucket
"""


TRADES_PER_SECOND = 10_000
TRADE_MINUTES = (10, 30, 60)
TRADES_RUNS = 10
GB = 1e9
MIN_FREE_GB = 4.0       # never leave less than this
# Points every 5 seconds, like the dashboard's 1-hour chart.
FROM_TRADES = """
    SELECT date_bin('5 seconds', time, '2020-01-01') AS time, sum(price * quantity) / sum(quantity) AS vwap,
           count(*) AS trade_count, sum(quantity) AS volume, avg(price) AS avg_price
    FROM trades WHERE symbol = $1 AND time > now() - $2::interval GROUP BY 1 ORDER BY 1
"""


async def build(conn: asyncpg.Connection) -> int:
    await conn.execute(SCHEMA.read_text())
    await conn.execute("""
        INSERT INTO trade_metrics
        SELECT t, s, w.size, 100 + random(), (1000 * w.seconds)::int, 300000 * w.seconds, 0.5, 100 + random()
        FROM (VALUES ('1s', 1), ('5s', 5), ('1m', 60)) AS w(size, seconds),
             unnest($1::text[]) AS s,
             generate_series(date_trunc('minute', now()) - INTERVAL '24 hours', now(), make_interval(secs => w.seconds)) AS t
    """, SYMBOLS, timeout=300)
    await conn.execute("CREATE TABLE plain AS SELECT * FROM trade_metrics ORDER BY time")
    await conn.execute("CREATE TABLE plain_indexed AS SELECT * FROM plain")
    await conn.execute("CREATE INDEX ON plain_indexed (symbol, window_size, time DESC)")
    await conn.execute("CALL refresh_continuous_aggregate('trade_metrics_5m', NULL, NULL)")
    await conn.execute("VACUUM ANALYZE")
    return await conn.fetchval("SELECT count(*) FROM trade_metrics")


async def measure(name: str, query, runs: int = RUNS) -> None:
    await query()    # warm the cache: a dashboard's data is always recent and hot
    times = []
    for _ in range(runs):
        start = time.perf_counter()
        rows = await query()
        times.append((time.perf_counter() - start) * 1000)
    times.sort()
    print(f"{name:<52}{len(rows):>6}{statistics.median(times):>10.1f}{times[int(runs * 0.95)]:>10.1f}")


def free_gb() -> float:
    return shutil.disk_usage(Path(__file__)).free / GB


async def measure_trades(conn: asyncpg.Connection) -> None:
    await conn.execute("CREATE UNLOGGED TABLE trades (time timestamptz, symbol text, price float8, quantity int)")
    print(f"\nOne symbol's VWAP and volume, a point every 5 seconds ({TRADES_RUNS} runs)")
    gb_per_minute = 0.05     # a guess, until the first stage has been measured
    for minutes in TRADE_MINUTES:
        await conn.execute("TRUNCATE trades")
        if free_gb() - gb_per_minute * minutes < MIN_FREE_GB:
            print(f"Stopped before {minutes} minutes of trades: {free_gb():.1f} GB free")
            return
        # In time order, as a live table would have them.
        await conn.execute("""
            INSERT INTO trades
            SELECT now() - make_interval(secs => ($1::int - n) / $2::float8), ($3::text[])[1 + n % 8],
                   100 + random(), 1 + (random() * 300)::int
            FROM generate_series(1, $1::int) AS n
        """, minutes * 60 * TRADES_PER_SECOND, TRADES_PER_SECOND, SYMBOLS, timeout=600)
        await conn.execute("VACUUM ANALYZE trades", timeout=300)
        size = await conn.fetchval("SELECT pg_total_relation_size('trades')") / GB
        gb_per_minute = size / minutes
        # All of it: building the table and measuring took a while.
        chart = lambda: conn.fetch(FROM_TRADES, "AAPL", timedelta(minutes=minutes + 10))
        name = f"{minutes} min, {minutes * 0.6:g} million trades, {size:.1f} GB"
        await measure(name, chart, TRADES_RUNS)
        if minutes == TRADE_MINUTES[0]:
            await conn.execute("CREATE INDEX trades_symbol_time ON trades (symbol, time)", timeout=300)
            await conn.execute("VACUUM ANALYZE trades", timeout=300)
            await measure(f"{name}, indexed", chart, TRADES_RUNS)
            await conn.execute("DROP INDEX trades_symbol_time")


async def main() -> None:
    admin = await asyncpg.connect(database="postgres", **SERVER)
    await admin.execute(f"DROP DATABASE IF EXISTS {NAME} WITH (FORCE)")
    await admin.execute(f"CREATE DATABASE {NAME}")
    try:
        conn = await asyncpg.connect(database=NAME, **SERVER)
        print(f"{await build(conn):,} rows, {RUNS} runs each, one client on the same machine\n")
        print(f"{'':<52}{'rows':>6}{'p50 ms':>10}{'p95 ms':>10}")
        await measure("Dashboard: symbol list", lambda: db.symbols(conn))
        await measure("Dashboard: 5-minute chart", lambda: db.metrics(conn, "5m", "AAPL"))
        await measure("Dashboard: 1-hour chart", lambda: db.metrics(conn, "1h", "AAPL"))
        await measure("Dashboard: heatmap", lambda: db.volume(conn, timedelta(hours=1)))
        bucket = "time_bucket('5 minutes', time)"
        for name, sql in (
            ("24h chart: PostgreSQL table, no index", CHART.format(bucket=bucket, table="plain")),
            ("24h chart: PostgreSQL table, indexed", CHART.format(bucket=bucket, table="plain_indexed")),
            ("24h chart: hypertable", CHART.format(bucket=bucket, table="trade_metrics")),
            ("24h chart: continuous aggregate", ROLLUP),
        ):
            await measure(name, lambda: conn.fetch(sql, "AAPL"))
        await measure_trades(conn)
        await measure("1 hour, from stored 5s windows (the dashboard)", lambda: db.metrics(conn, "1h", "AAPL"))
        await conn.close()
    finally:
        await admin.execute(f"DROP DATABASE IF EXISTS {NAME} WITH (FORCE)")
        await admin.close()


if __name__ == "__main__":
    asyncio.run(main())
