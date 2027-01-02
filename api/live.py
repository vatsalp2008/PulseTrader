"""Live feed: new database rows, fanned out to WebSocket clients.

One task polls TimescaleDB four times a second however many clients are connected.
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

POLL_SECONDS = 0.25
# Each poll re-reads from this long before the newest row seen and skips rows
# already sent, because rows don't become visible in time order (symbols are
# written at different moments). Measured from the newest row, not from now: after
# an outage the missed windows are written late, and must still be sent.
OVERLAP = timedelta(seconds=30)
FIRST_LOOKBACK = timedelta(hours=1)
# Messages a client may fall behind by before it is disconnected.
CLIENT_QUEUE_SIZE = 30


class Client:
    def __init__(self, queue_size: int) -> None:
        self.queue: asyncio.Queue[str] = asyncio.Queue(queue_size)
        self.too_slow = asyncio.Event()


class Channel:
    """Fans messages out to clients. One slow client never delays the others.

    With `latest_only`, each message replaces the one before it, so a client that
    falls behind skips to the newest. Otherwise it would miss something, and is
    disconnected so that it reloads.
    """

    def __init__(self, latest_only: bool = False) -> None:
        self._latest_only = latest_only
        self._clients: set[Client] = set()

    def __len__(self) -> int:
        return len(self._clients)

    def join(self) -> Client:
        client = Client(1 if self._latest_only else CLIENT_QUEUE_SIZE)
        self._clients.add(client)
        return client

    def leave(self, client: Client) -> None:
        self._clients.discard(client)

    def publish(self, message: str) -> None:
        for client in list(self._clients):
            if self._latest_only and client.queue.full():
                client.queue.get_nowait()
            try:
                client.queue.put_nowait(message)
            except asyncio.QueueFull:
                client.too_slow.set()
                self._clients.discard(client)


class NewRows:
    """Filters an overlapping read down to what hasn't been sent yet."""

    def __init__(self, key: Callable[[BaseModel], tuple]) -> None:
        self._key = key
        self._seen: dict[tuple, BaseModel] = {}

    def take(self, rows: list) -> tuple[list, list]:
        """(new rows, rows that changed since they were sent)"""
        new, corrected = [], []
        for row in rows:
            key = self._key(row)
            sent = self._seen.get(key)
            if sent != row:
                self._seen[key] = row
                (new if sent is None else corrected).append(row)
        if rows:
            # Rows that have left the overlap can't be read again.
            oldest = min(r.time for r in rows)
            self._seen = {k: r for k, r in self._seen.items() if r.time >= oldest}
        return new, corrected


def message(rows: list) -> str:
    return "[" + ",".join(r.model_dump_json() for r in rows) + "]"


async def tail(
    fetch: Callable[[datetime], Awaitable[list]],
    key: Callable[[BaseModel], tuple],
    channel: Channel,
    poll_seconds: float = POLL_SECONDS,
    on_new: Callable[[list], None] = lambda rows: None,
) -> None:
    """Publish new and corrected rows forever. Survives database outages.

    `fetch(since)` returns rows for windows that ended after `since`.
    """
    new_rows = NewRows(key)
    since = datetime.now(timezone.utc) - FIRST_LOOKBACK
    primed = False
    while True:
        try:
            rows = await fetch(since)
            new, corrected = new_rows.take(rows)
            if rows:
                since = max(since, max(r.time for r in rows) - OVERLAP)
            # The first read is history, which clients load over REST.
            if primed and (new or corrected):
                channel.publish(message(new + corrected))
                on_new(new)
            primed = True
        except Exception:
            log.exception("live feed read failed; retrying")
        await asyncio.sleep(poll_seconds)
