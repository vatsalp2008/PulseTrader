"""PulseTrader API: REST for initial page load, WebSockets for live updates.

Run (host):   uvicorn api.main:app --port 8000
Run (docker): handled by the `api` compose service.
"""
from __future__ import annotations

import asyncio
import re
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import Annotated

from fastapi import Depends, FastAPI, HTTPException, Query, Request, WebSocket, WebSocketDisconnect

from api import db
from api.live import OVERLAP, Channel, tail
from api.models import Anomaly, Health, Metric, Range, SymbolSummary

STALE_AFTER_SECONDS = 15.0
_DURATION = re.compile(r"([1-9]\d{0,3})([smh])")
_UNITS = {"s": "seconds", "m": "minutes", "h": "hours"}
_MAX_SINCE = timedelta(hours=24)


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.pool = pool = await db.create_pool()
    app.state.metrics = Channel()
    app.state.anomalies = Channel()
    tasks = [
        asyncio.create_task(tail(
            lambda: db.recent_metrics(pool, OVERLAP),
            lambda r: (r.time, r.symbol, r.window_size),
            app.state.metrics,
        )),
        asyncio.create_task(tail(
            lambda: db.anomalies(pool, OVERLAP),
            lambda r: (r.time, r.symbol, r.alert_type),
            app.state.anomalies,
        )),
    ]
    yield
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


@app.get("/api/symbols")
async def get_symbols(conn: Db) -> list[SymbolSummary]:
    return await db.symbols(conn)


@app.get("/api/metrics")
async def get_metrics(conn: Db, window: Range = "5m", symbol: Symbol = None) -> list[Metric]:
    return await db.metrics(conn, window, symbol)


@app.get("/api/anomalies")
async def get_anomalies(
    conn: Db,
    since: Annotated[timedelta, Depends(parse_since)],
    symbol: Symbol = None,
    limit: Annotated[int, Query(ge=1, le=1000)] = 200,
) -> list[Anomaly]:
    return await db.anomalies(conn, since, symbol, limit)


@app.get("/api/health")
async def get_health(request: Request, conn: Db) -> Health:
    fresh = await db.freshness(conn)
    age = fresh["data_age_seconds"]
    status = "no_data" if age is None else "stale" if age > STALE_AFTER_SECONDS else "ok"
    if status != "ok":
        fresh["trades_per_second"] = 0.0  # the query's rate describes the past, not now
    state = request.app.state
    return Health(
        status=status, connected_clients=len(state.metrics) + len(state.anomalies), **fresh
    )


@app.websocket("/ws/metrics")
async def ws_metrics(ws: WebSocket) -> None:
    await _stream(ws, ws.app.state.metrics)


@app.websocket("/ws/anomalies")
async def ws_anomalies(ws: WebSocket) -> None:
    await _stream(ws, ws.app.state.anomalies)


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
