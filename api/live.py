"""Live feed: new database rows, fanned out to WebSocket clients.

One task polls TimescaleDB once a second however many clients are connected.
Reading the tables (not Kafka) means the feed works the same whether the Python
aggregator or the Flink jobs are writing them.
"""
from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta, timezone

from pydantic import BaseModel

log = logging.getLogger("pulsetrader.live")

POLL_SECONDS = 1.0
# Each poll re-reads from this long before the newest row seen and skips rows
# already sent, because rows don't become visible in time order (symbols are
# written at different moments). Measured from the newest row, not from now: after
# an outage the missed windows are written late, and must still be sent.
OVERLAP = timedelta(seconds=30)
FIRST_LOOKBACK = timedelta(hours=1)
# Messages a client may fall behind by before it is disconnected.
CLIENT_QUEUE_SIZE = 30


class Client:
    def __init__(self) -> None:
        self.queue: asyncio.Queue[str] = asyncio.Queue(CLIENT_QUEUE_SIZE)
        self.too_slow = asyncio.Event()


class Channel:
    """Fans messages out to clients. One slow client never delays the others."""

    def __init__(self) -> None:
        self._clients: set[Client] = set()

    def __len__(self) -> int:
        return len(self._clients)

    def join(self) -> Client:
        client = Client()
        self._clients.add(client)
        return client

    def leave(self, client: Client) -> None:
        self._clients.discard(client)

    def publish(self, message: str) -> None:
        for client in list(self._clients):
            try:
                client.queue.put_nowait(message)
            except asyncio.QueueFull:
                client.too_slow.set()
                self._clients.discard(client)


class NewRows:
    """Filters an overlapping read down to rows not seen before."""

    def __init__(self, key: Callable[[BaseModel], tuple]) -> None:
        self._key = key
        self._seen: dict[tuple, datetime] = {}

    def take(self, rows: list) -> list:
        fresh = []
        for row in rows:
            key = self._key(row)
            if key not in self._seen:
                self._seen[key] = row.time
                fresh.append(row)
        if rows:
            # Rows that have left the overlap can't be read again.
            oldest = min(r.time for r in rows)
            self._seen = {k: t for k, t in self._seen.items() if t >= oldest}
        return fresh


def message(rows: list) -> str:
    return "[" + ",".join(r.model_dump_json() for r in rows) + "]"


async def tail(
    fetch: Callable[[datetime], Awaitable[list]],
    key: Callable[[BaseModel], tuple],
    channel: Channel,
    poll_seconds: float = POLL_SECONDS,
    on_new: Callable[[list], None] = lambda rows: None,
) -> None:
    """Publish new rows forever. Survives database outages.

    `fetch(since)` returns rows for windows that ended after `since`.
    """
    new_rows = NewRows(key)
    since = datetime.now(timezone.utc) - FIRST_LOOKBACK
    primed = False
    while True:
        try:
            rows = await fetch(since)
            fresh = new_rows.take(rows)
            if rows:
                since = max(since, max(r.time for r in rows) - OVERLAP)
            # The first read is history, which clients load over REST.
            if fresh and primed:
                channel.publish(message(fresh))
                on_new(fresh)
            primed = True
        except Exception:
            log.exception("live feed read failed; retrying")
        await asyncio.sleep(poll_seconds)
