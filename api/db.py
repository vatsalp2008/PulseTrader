"""TimescaleDB reads.

Every function takes anything with asyncpg's `fetch`/`fetchrow` (a pool or a
single connection).
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta

import asyncpg

from api.models import Anomaly, Metric, SymbolSummary

# How far back each range looks, and which window size it plots.
RANGES: dict[str, tuple[timedelta, str]] = {
    "1m": (timedelta(minutes=1), "1s"),
    "5m": (timedelta(minutes=5), "1s"),
    "1h": (timedelta(hours=1), "5s"),
}

_METRIC_COLUMNS = """
    time, symbol, window_size, vwap::float8 AS vwap, trade_count, volume,
    buy_ratio::float8 AS buy_ratio, avg_price::float8 AS avg_price
"""
_ANOMALY_COLUMNS = """
    time, symbol, alert_type, severity, z_score::float8 AS z_score,
    observed::float8 AS observed, baseline::float8 AS baseline, description
"""


async def create_pool() -> asyncpg.Pool:
    return await asyncpg.create_pool(
        host=os.getenv("TIMESCALE_HOST", "localhost"),
        port=int(os.getenv("TIMESCALE_PORT", "15432")),
        database=os.getenv("TIMESCALE_DB", "pulsetrader"),
        user=os.getenv("TIMESCALE_USER", "pulsetrader"),
        password=os.getenv("TIMESCALE_PASSWORD", "pulsetrader"),
        min_size=1,
        max_size=8,
        command_timeout=10,
    )


async def symbols(db) -> list[SymbolSummary]:
    rows = await db.fetch(
        """
        SELECT symbol,
               last(avg_price, time)::float8  AS last_price,
               max(time)                      AS last_time,
               first(avg_price, time)::float8 AS reference_price,
               min(time)                      AS reference_time
        FROM trade_metrics
        WHERE window_size = '1s' AND time > now() - INTERVAL '1 hour'
        GROUP BY symbol
        ORDER BY symbol
        """
    )
    return [SymbolSummary(**r) for r in rows]


async def metrics(db, range_: str, symbol: str | None = None) -> list[Metric]:
    lookback, window_size = RANGES[range_]
    rows = await db.fetch(
        f"""
        SELECT {_METRIC_COLUMNS} FROM trade_metrics
        WHERE window_size = $1 AND time > now() - $2::interval
          AND ($3::text IS NULL OR symbol = $3)
        ORDER BY time, symbol
        """,
        window_size, lookback, symbol,
    )
    return [Metric(**r) for r in rows]


async def volume(db, since: timedelta) -> list[Metric]:
    """1-minute windows for every symbol, oldest first."""
    rows = await db.fetch(
        f"""
        SELECT {_METRIC_COLUMNS} FROM trade_metrics
        WHERE window_size = '1m' AND time > now() - $1::interval
        ORDER BY time, symbol
        """,
        since,
    )
    return [Metric(**r) for r in rows]


async def anomalies(
    db, since: timedelta, symbol: str | None = None, limit: int = 200
) -> list[Anomaly]:
    """Newest first."""
    rows = await db.fetch(
        f"""
        SELECT {_ANOMALY_COLUMNS} FROM anomaly_events
        WHERE time > now() - $1::interval AND ($2::text IS NULL OR symbol = $2)
        ORDER BY time DESC, symbol, alert_type
        LIMIT $3
        """,
        since, symbol, limit,
    )
    return [Anomaly(**r) for r in rows]


async def metrics_since(db, since: datetime) -> list[Metric]:
    """Windows of every size that ended after `since`, oldest first. For the live feed."""
    rows = await db.fetch(
        f"""
        SELECT {_METRIC_COLUMNS} FROM trade_metrics
        WHERE time > $1::timestamptz - INTERVAL '1 minute'   -- the longest window; uses the index
          AND time + window_size::interval > $1
        ORDER BY time, symbol
        """,
        since,
    )
    return [Metric(**r) for r in rows]


async def anomalies_since(db, since: datetime) -> list[Anomaly]:
    """Oldest first. For the live feed."""
    rows = await db.fetch(
        f"SELECT {_ANOMALY_COLUMNS} FROM anomaly_events WHERE time > $1 ORDER BY time, symbol",
        since,
    )
    return [Anomaly(**r) for r in rows]


async def freshness(db) -> dict:
    """Newest window, its age, and trades/sec over the 10 windows before it."""
    return dict(await db.fetchrow(
        """
        WITH newest AS (
            SELECT max(time) AS t FROM trade_metrics
            WHERE window_size = '1s' AND time > now() - INTERVAL '1 hour'
        )
        SELECT newest.t AS last_metric_time,
               EXTRACT(EPOCH FROM now() - newest.t)::float8 AS data_age_seconds,
               (SELECT COALESCE(sum(trade_count), 0) / 10.0 FROM trade_metrics
                WHERE window_size = '1s' AND time <  newest.t
                  AND time >= newest.t - INTERVAL '10 seconds')::float8 AS trades_per_second
        FROM newest
        """
    ))
