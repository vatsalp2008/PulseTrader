"""Time the dashboard's queries, and a 24-hour chart with and without TimescaleDB.

    make bench-queries

Builds a separate database with 24 hours of made-up metrics at the live rate
(8 symbols, every 1s, 5s and 1m window), measures, and deletes it. The live
database is not touched.
"""
from __future__ import annotations

import asyncio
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


async def measure(name: str, query) -> None:
    await query()    # warm the cache: a dashboard's data is always recent and hot
    times = []
    for _ in range(RUNS):
        start = time.perf_counter()
        rows = await query()
        times.append((time.perf_counter() - start) * 1000)
    times.sort()
    print(f"{name:<52}{len(rows):>6}{statistics.median(times):>10.1f}{times[int(RUNS * 0.95)]:>10.1f}")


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
        await conn.close()
    finally:
        await admin.execute(f"DROP DATABASE IF EXISTS {NAME} WITH (FORCE)")
        await admin.close()


if __name__ == "__main__":
    asyncio.run(main())
