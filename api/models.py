"""Response shapes shared by the REST endpoints and the WebSocket messages."""
from __future__ import annotations

from datetime import datetime
from enum import IntEnum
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


StageState = Literal["running", "starting", "stalled", "stopped", "unknown"]


class Stage(BaseModel):
    """One step of the pipeline."""
    name: str
    reads: str
    state: StageState
    trades_per_second: float | None = None
    # Consumer lag: trades in Kafka it hasn't confirmed. Flink confirms at each
    # checkpoint, at most 5s apart, so a healthy job shows up to about 5s.
    waiting: int | None = None
    seconds_behind: float | None = None
    restarts: int | None = None
    checkpoint_age_seconds: float | None = None


class RejectedMessage(BaseModel):
    time: datetime
    reason: str
    detail: str
    source: str


class Rejected(BaseModel):
    past_hour: int
    by_reason: dict[str, int]
    latest: list[RejectedMessage]


class Delay(BaseModel):
    """Seconds from the end of a 1s window until it was sent to dashboards."""
    p50: float
    p95: float
    p99: float
    windows: int


class PriceDelay(BaseModel):
    """Milliseconds from a trade entering Kafka until its price was sent to dashboards."""
    p50_ms: int
    p95_ms: int
    p99_ms: int
    trades: int


class Pipeline(BaseModel):
    """None means that part couldn't be read."""
    time: datetime
    ingest_per_second: float | None
    stages: list[Stage]
    rejected: Rejected | None
    delay: Delay | None
    price_delay: PriceDelay | None = None


class Health(BaseModel):
    status: Literal["ok", "stale", "no_data"]
    last_metric_time: datetime | None
    # Age of the newest 1s window. About two seconds is normal: a window must end
    # and its trades must be committed before it is written.
    data_age_seconds: float | None
    trades_per_second: float
    connected_clients: int
    # None until the first report, a few seconds after the API starts.
    pipeline: Pipeline | None = None


class ReplaySpeed(IntEnum):     # not a Literal, which would refuse the "2" in a URL
    NORMAL = 1
    DOUBLE = 2
    FIVE_TIMES = 5


class ReplayRange(BaseModel):
    """The first and last minute a replay can start from."""
    earliest: datetime
    latest: datetime


class ReplayControl(BaseModel):
    """What a viewer can send during a replay."""
    speed: ReplaySpeed
