"""Simulator configuration.

Defaults target a host run (localhost + remapped host ports). Inside Docker the
relevant values are overridden via environment variables (see docker-compose).
"""
from __future__ import annotations

import os
from pathlib import Path

# --- Paths -----------------------------------------------------------------
REPO_ROOT = Path(__file__).resolve().parent.parent
SCHEMA_DIR = Path(os.getenv("SCHEMA_DIR", str(REPO_ROOT / "schemas")))
TRADE_EVENT_SCHEMA = SCHEMA_DIR / "trade_event.avsc"
INJECTED_ANOMALY_SCHEMA = SCHEMA_DIR / "injected_anomaly.avsc"

# --- Symbols & per-symbol price model --------------------------------------
# base_price : seeded starting price
# mu         : annualized drift (GBM)
# sigma      : annualized volatility (GBM)
# weight     : relative trade frequency (liquidity)
# exchange   : listing venue
SYMBOL_PARAMS: dict[str, dict] = {
    "AAPL":  {"base_price": 189.00, "mu": 0.08, "sigma": 0.28, "weight": 1.4, "exchange": "NASDAQ"},
    "GOOGL": {"base_price": 175.00, "mu": 0.07, "sigma": 0.30, "weight": 1.0, "exchange": "NASDAQ"},
    "MSFT":  {"base_price": 420.00, "mu": 0.09, "sigma": 0.26, "weight": 1.2, "exchange": "NASDAQ"},
    "TSLA":  {"base_price": 245.00, "mu": 0.05, "sigma": 0.55, "weight": 1.6, "exchange": "NASDAQ"},
    "NVDA":  {"base_price": 120.00, "mu": 0.15, "sigma": 0.50, "weight": 1.8, "exchange": "NASDAQ"},
    "SPY":   {"base_price": 545.00, "mu": 0.06, "sigma": 0.15, "weight": 2.0, "exchange": "NYSE_ARCA"},
    "QQQ":   {"base_price": 480.00, "mu": 0.07, "sigma": 0.18, "weight": 1.7, "exchange": "NASDAQ"},
    "AMZN":  {"base_price": 185.00, "mu": 0.08, "sigma": 0.32, "weight": 1.1, "exchange": "NASDAQ"},
}
SYMBOLS: list[str] = list(SYMBOL_PARAMS.keys())

# Trading-year length in seconds, used to scale GBM increments to wall-clock dt.
# 252 trading days * 6.5 hours * 3600 s.
SECONDS_PER_TRADING_YEAR = 252 * 6.5 * 3600

# --- Throughput ------------------------------------------------------------
EVENTS_PER_SECOND = int(os.getenv("EVENTS_PER_SECOND", "10000"))
BATCHES_PER_SECOND = int(os.getenv("BATCHES_PER_SECOND", "20"))  # 50ms cadence

# --- Trade composition -----------------------------------------------------
NUM_TRADERS = int(os.getenv("NUM_TRADERS", "500"))
BUY_PROBABILITY = float(os.getenv("BUY_PROBABILITY", "0.5"))
LIMIT_ORDER_PROBABILITY = float(os.getenv("LIMIT_ORDER_PROBABILITY", "0.25"))
MICRO_NOISE_SIGMA = float(os.getenv("MICRO_NOISE_SIGMA", "0.0002"))  # per-trade price jitter

# Volume model: quantity ~ LogNormal(log_mean, log_sigma). Defaults give a
# median around ~148 shares (matches the spec's example).
VOLUME_LOG_MEAN = float(os.getenv("VOLUME_LOG_MEAN", "5.0"))
VOLUME_LOG_SIGMA = float(os.getenv("VOLUME_LOG_SIGMA", "1.2"))
MAX_QUANTITY = int(os.getenv("MAX_QUANTITY", "100000"))

# --- Late trades -----------------------------------------------------------
# Share of trades held back for up to LATE_TRADE_MAX_MS before sending, as if
# they took a slow route. Off by default. Results count trades up to 2s late.
LATE_TRADE_SHARE = float(os.getenv("LATE_TRADE_SHARE", "0"))
LATE_TRADE_MAX_MS = int(os.getenv("LATE_TRADE_MAX_MS", "1500"))

# --- Anomaly injection -----------------------------------------------------
# Spec calls for ~1 anomaly per 5 minutes (realistic). For a watchable demo the
# default cadence is shorter; bump ANOMALY_MEAN_INTERVAL_SECONDS to 300 for the
# realistic setting.
ANOMALY_MEAN_INTERVAL_SECONDS = float(os.getenv("ANOMALY_MEAN_INTERVAL_SECONDS", "45"))
ANOMALY_ENABLED = os.getenv("ANOMALY_ENABLED", "true").lower() == "true"
# Share of anomalies that last 5 to 30 seconds instead of up to 5.
LONG_ANOMALY_SHARE = float(os.getenv("LONG_ANOMALY_SHARE", "0.25"))

# --- Determinism -----------------------------------------------------------
# Empty => nondeterministic. Set an int for reproducible runs/tests.
_seed = os.getenv("SEED", "").strip()
SEED: int | None = int(_seed) if _seed else None

# --- Kafka / Schema Registry ----------------------------------------------
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081")
RAW_TRADES_TOPIC = os.getenv("RAW_TRADES_TOPIC", "raw-trades")
# What was injected and when, to judge the detector by. Nothing in the pipeline reads it.
INJECTED_ANOMALIES_TOPIC = os.getenv("INJECTED_ANOMALIES_TOPIC", "injected-anomalies")

# How often to log a throughput line.
STATS_INTERVAL_SECONDS = float(os.getenv("STATS_INTERVAL_SECONDS", "2.0"))
