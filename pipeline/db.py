"""TimescaleDB writer for the reference aggregator.

Thin wrapper over psycopg2 with batched inserts into the two hypertables.
"""
from __future__ import annotations

import os
from datetime import datetime, timezone

import psycopg2
from psycopg2.extras import execute_values


def _dsn() -> dict:
    return {
        "host": os.getenv("TIMESCALE_HOST", "localhost"),
        "port": int(os.getenv("TIMESCALE_PORT", "15432")),
        "dbname": os.getenv("TIMESCALE_DB", "pulsetrader"),
        "user": os.getenv("TIMESCALE_USER", "pulsetrader"),
        "password": os.getenv("TIMESCALE_PASSWORD", "pulsetrader"),
    }


def ts_to_dt(epoch_ms: int) -> datetime:
    return datetime.fromtimestamp(epoch_ms / 1000.0, tz=timezone.utc)


class TimescaleWriter:
    def __init__(self) -> None:
        self._conn = psycopg2.connect(**_dsn())
        self._conn.autocommit = True

    def write_metrics(self, rows: list[tuple]) -> None:
        """rows: (time, symbol, window_size, vwap, trade_count, volume, buy_ratio, avg_price)

        Upserts on (symbol, window_size, time). After a restart Kafka may replay
        trades for a window that was already written; the more complete version
        of that window wins, so there is always exactly one row per window.
        """
        if not rows:
            return
        with self._conn.cursor() as cur:
            execute_values(
                cur,
                """
                INSERT INTO trade_metrics
                    (time, symbol, window_size, vwap, trade_count, volume, buy_ratio, avg_price)
                VALUES %s
                ON CONFLICT (symbol, window_size, time) DO UPDATE SET
                    vwap        = EXCLUDED.vwap,
                    trade_count = EXCLUDED.trade_count,
                    volume      = EXCLUDED.volume,
                    buy_ratio   = EXCLUDED.buy_ratio,
                    avg_price   = EXCLUDED.avg_price
                WHERE EXCLUDED.trade_count > trade_metrics.trade_count
                """,
                rows,
            )

    def write_anomalies(self, rows: list[tuple]) -> None:
        """rows: (time, symbol, alert_type, severity, z_score, observed, baseline, description)"""
        if not rows:
            return
        with self._conn.cursor() as cur:
            execute_values(
                cur,
                """
                INSERT INTO anomaly_events
                    (time, symbol, alert_type, severity, z_score, observed, baseline, description)
                VALUES %s
                ON CONFLICT (symbol, alert_type, time) DO NOTHING
                """,
                rows,
            )

    def close(self) -> None:
        try:
            self._conn.close()
        except Exception:
            pass
