-- PulseTrader TimescaleDB schema.
-- Runs on first container start, and again on every `make up` so existing
-- databases pick up additions. Every statement must be safe to repeat.
-- Holds aggregated metrics + anomaly events emitted by the Flink jobs.

CREATE EXTENSION IF NOT EXISTS timescaledb;

-- ---------------------------------------------------------------------------
-- trade_metrics: windowed aggregates per symbol (written by the windowed-aggregator job)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS trade_metrics (
    time        TIMESTAMPTZ   NOT NULL,
    symbol      TEXT          NOT NULL,
    window_size TEXT          NOT NULL,          -- '1s' | '5s' | '1m'
    vwap        NUMERIC(14,4),
    trade_count INTEGER,
    volume      BIGINT,
    buy_ratio   NUMERIC(5,4),
    avg_price   NUMERIC(14,4)
);

SELECT create_hypertable('trade_metrics', 'time', if_not_exists => TRUE);

CREATE INDEX IF NOT EXISTS idx_trade_metrics_symbol_time
    ON trade_metrics (symbol, time DESC);

-- One row per window. Lets the writer upsert, so a replay after a restart
-- updates the existing row instead of adding a second, partial one.
CREATE UNIQUE INDEX IF NOT EXISTS uq_trade_metrics_window
    ON trade_metrics (symbol, window_size, time DESC);

-- ---------------------------------------------------------------------------
-- anomaly_events: alerts emitted by the anomaly detector job
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS anomaly_events (
    time        TIMESTAMPTZ   NOT NULL,
    symbol      TEXT          NOT NULL,
    alert_type  TEXT          NOT NULL,          -- PRICE_SPIKE | VOLUME_SURGE | TRADE_VELOCITY
    severity    TEXT          NOT NULL,          -- HIGH | MEDIUM | LOW
    z_score     NUMERIC(10,4),
    observed    NUMERIC(14,4),
    baseline    NUMERIC(14,4),
    description TEXT
);

SELECT create_hypertable('anomaly_events', 'time', if_not_exists => TRUE);

-- One row per alert, so replays after a failure don't add copies.
CREATE UNIQUE INDEX IF NOT EXISTS uq_anomaly_events_alert
    ON anomaly_events (symbol, alert_type, time DESC);

CREATE INDEX IF NOT EXISTS idx_anomaly_events_symbol_time
    ON anomaly_events (symbol, time DESC);

CREATE INDEX IF NOT EXISTS idx_anomaly_events_type_time
    ON anomaly_events (alert_type, time DESC);

-- ---------------------------------------------------------------------------
-- Continuous aggregate: 5-minute rollups for fast dashboard range queries.
-- Built off the 5s-window rows so the rollup is well-defined.
-- ---------------------------------------------------------------------------
CREATE MATERIALIZED VIEW IF NOT EXISTS trade_metrics_5m
    WITH (timescaledb.continuous) AS
SELECT time_bucket('5 minutes', time) AS bucket,
       symbol,
       AVG(vwap)        AS avg_vwap,
       SUM(volume)      AS total_volume,
       SUM(trade_count) AS trade_count
FROM trade_metrics
WHERE window_size = '5s'
GROUP BY bucket, symbol
WITH NO DATA;

-- Keep the rollup current: refresh data older than 1 min, up to 5 min ago,
-- on a 1-minute cadence.
SELECT add_continuous_aggregate_policy('trade_metrics_5m',
    start_offset      => INTERVAL '1 hour',
    end_offset        => INTERVAL '1 minute',
    schedule_interval => INTERVAL '1 minute',
    if_not_exists     => TRUE);

-- ---------------------------------------------------------------------------
-- Retention: drop raw metric rows older than 7 days (dashboard is real-time;
-- long-range views are served by the continuous aggregate).
-- ---------------------------------------------------------------------------
SELECT add_retention_policy('trade_metrics', INTERVAL '7 days', if_not_exists => TRUE);
