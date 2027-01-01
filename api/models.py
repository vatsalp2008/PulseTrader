"""Response shapes shared by the REST endpoints and the WebSocket messages."""
from __future__ import annotations

from datetime import datetime
from typing import Literal

from pydantic import BaseModel

Range = Literal["1m", "5m", "1h"]
AlertType = Literal["PRICE_SPIKE", "VOLUME_SURGE", "TRADE_VELOCITY"]
Severity = Literal["LOW", "MEDIUM", "HIGH"]


class Metric(BaseModel):
    time: datetime
    symbol: str
    window_size: str
    vwap: float
    trade_count: int
    volume: int
    buy_ratio: float
    avg_price: float


class Anomaly(BaseModel):
    time: datetime
    symbol: str
    alert_type: AlertType
    severity: Severity
    z_score: float
    observed: float
    baseline: float
    description: str


class SymbolSummary(BaseModel):
    symbol: str
    last_price: float
    last_time: datetime
    # Oldest price in the past hour: the reference for the "change" column.
    reference_price: float
    reference_time: datetime


class Health(BaseModel):
    status: Literal["ok", "stale", "no_data"]
    last_metric_time: datetime | None
    # Age of the newest 1s window. A few seconds is normal: a window must end,
    # then wait 2s for late trades, before it is written.
    data_age_seconds: float | None
    trades_per_second: float
    connected_clients: int
