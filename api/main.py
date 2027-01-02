"""PulseTrader API: REST for initial page load, WebSockets for live updates and replays.

Run (host):   uvicorn api.main:app --port 8000
Run (docker): handled by the `api` compose service.
"""
from __future__ import annotations

import asyncio
import re
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import Annotated

from confluent_kafka import KafkaException
from fastapi import (
    Depends, FastAPI, HTTPException, Query, Request, Response, WebSocket, WebSocketDisconnect,
)
from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, generate_latest
from pydantic import AwareDatetime

from api import db, replay
from api.health import DelayTracker, HealthMonitor, report
from api.live import Channel, tail
from api.metrics import DelayHistogram, PriceDelayCollector, ReportCollector
from api.models import (
    Anomaly, Health, Metric, Pipeline, Range, ReplayRange, ReplaySpeed, SymbolSummary,
)
from api.prices import PriceDelays, PriceFeed

_DURATION = re.compile(r"([1-9]\d{0,3})([smh])")
_UNITS = {"s": "seconds", "m": "minutes", "h": "hours"}
_MAX_SINCE = timedelta(hours=24)


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.pool = pool = await db.create_pool()
    app.state.metrics = Channel()
    app.state.anomalies = Channel()
    app.state.health = Channel()
    app.state.prices = Channel(latest_only=True)
    delays, price_delays = DelayTracker(), PriceDelays()
    app.state.monitor = monitor = HealthMonitor(delays, price_delays)

    app.state.registry = registry = CollectorRegistry()
    histogram = DelayHistogram(registry)
    newest_report: Health | None = None
    registry.register(ReportCollector(lambda: newest_report))
    registry.register(PriceDelayCollector(price_delays))

    async def publish_health(pipeline: Pipeline) -> None:
        nonlocal newest_report
        newest_report = await _health(app, pool)
        app.state.health.publish(newest_report.model_dump_json())

    def observe_delays(rows: list[Metric]) -> None:
        delays.observe(rows)
        histogram.observe(rows)

    def send_prices(message: str, entered: list[int]) -> None:
        app.state.prices.publish(message)
        price_delays.observe(entered)

    prices = PriceFeed(send_prices)
    prices.start()
    tasks = [
        asyncio.create_task(tail(
            lambda since: db.metrics_since(pool, since),
            lambda r: (r.time, r.symbol, r.window_size),
            app.state.metrics,
            on_new=observe_delays,
        )),
        asyncio.create_task(tail(
            lambda since: db.anomalies_since(pool, since),
            lambda r: (r.time, r.symbol, r.alert_type),
            app.state.anomalies,
        )),
        asyncio.create_task(monitor.run(publish_health)),
    ]
    yield
    await asyncio.to_thread(prices.stop)
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    await pool.close()


app = FastAPI(title="PulseTrader API", lifespan=lifespan)


def get_db(request: Request):
    return request.app.state.pool


def parse_since(since: Annotated[str, Query(examples=["15m"])] = "1h") -> timedelta:
    match = _DURATION.fullmatch(since)
    if not match:
        raise HTTPException(422, "since must look like 30s, 15m or 1h")
    duration = timedelta(**{_UNITS[match[2]]: int(match[1])})
    if duration > _MAX_SINCE:
        raise HTTPException(422, "since can be at most 24h")
    return duration


Db = Annotated[object, Depends(get_db)]
Symbol = Annotated[str | None, Query(pattern=r"^[A-Z.]{1,10}$")]
At = Annotated[AwareDatetime | None, Query(description="What was known at this time. Now, if left out.")]


@app.get("/api/symbols")
async def get_symbols(conn: Db, at: At = None) -> list[SymbolSummary]:
    return await db.symbols(conn, at)


@app.get("/api/metrics")
async def get_metrics(
    conn: Db, window: Range = "5m", symbol: Symbol = None, at: At = None
) -> list[Metric]:
    return await db.metrics(conn, window, symbol, at)


@app.get("/api/volume")
async def get_volume(
    conn: Db, since: Annotated[timedelta, Depends(parse_since)], at: At = None
) -> list[Metric]:
    """1-minute windows for every symbol, for the heatmap."""
    return await db.volume(conn, since, at)


@app.get("/api/anomalies")
async def get_anomalies(
    conn: Db,
    since: Annotated[timedelta, Depends(parse_since)],
    symbol: Symbol = None,
    limit: Annotated[int, Query(ge=1, le=1000)] = 200,
    at: At = None,
) -> list[Anomaly]:
    return await db.anomalies(conn, since, symbol, limit, at)


@app.get("/api/replay")
async def get_replay_range() -> ReplayRange | None:
    """Which minutes Kafka still has all the trades for."""
    try:
        return await asyncio.to_thread(replay.available)
    except KafkaException as error:
        raise HTTPException(503, "can't reach Kafka") from error


@app.get("/api/health")
async def get_health(request: Request, conn: Db) -> Health:
    return await _health(request.app, conn)


async def _health(app: FastAPI, conn) -> Health:
    state = app.state
    return report(
        await db.freshness(conn), state.monitor.pipeline, len(state.metrics) + len(state.anomalies)
    )


@app.get("/metrics", include_in_schema=False)
async def prometheus_metrics(request: Request) -> Response:
    return Response(generate_latest(request.app.state.registry), media_type=CONTENT_TYPE_LATEST)


@app.websocket("/ws/metrics")
async def ws_metrics(ws: WebSocket) -> None:
    await _stream(ws, ws.app.state.metrics)


@app.websocket("/ws/prices")
async def ws_prices(ws: WebSocket) -> None:
    await _stream(ws, ws.app.state.prices)


@app.websocket("/ws/anomalies")
async def ws_anomalies(ws: WebSocket) -> None:
    await _stream(ws, ws.app.state.anomalies)


@app.websocket("/ws/health")
async def ws_health(ws: WebSocket) -> None:
    await _stream(ws, ws.app.state.health)


@app.websocket("/ws/replay")
async def ws_replay(ws: WebSocket, start: AwareDatetime, speed: ReplaySpeed = 1) -> None:
    """Past trades, calculated again. Send {"speed": 5} to change the speed."""
    await replay.play(ws, ws.app.state.pool, start, speed)


async def _stream(ws: WebSocket, channel: Channel) -> None:
    """Send the channel to one client until it disconnects or falls behind."""
    await ws.accept()
    client = channel.join()

    async def send() -> None:
        while True:
            await ws.send_text(await client.queue.get())

    async def until_disconnect() -> None:
        while True:
            await ws.receive_text()

    tasks = [asyncio.create_task(c) for c in (send(), until_disconnect(), client.too_slow.wait())]
    try:
        await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
    finally:
        channel.leave(client)
        for task in tasks:
            task.cancel()
        results = await asyncio.gather(*tasks, return_exceptions=True)
    if client.too_slow.is_set():
        await ws.close(code=1013, reason="client too slow")
    for result in results:
        expected = (WebSocketDisconnect, asyncio.CancelledError, RuntimeError)
        if isinstance(result, Exception) and not isinstance(result, expected):
            raise result
