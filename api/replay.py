"""Replay: past trades from Kafka, calculated again and sent as if they were live.

replay_worker.py does the reading and the arithmetic. This side sends each
message when it is due, at the speed the viewer chose.
"""
from __future__ import annotations

import asyncio
import json
import logging
import sys
import time
from datetime import datetime, timedelta, timezone

from confluent_kafka import KafkaException, TopicPartition
from fastapi import WebSocket, WebSocketDisconnect
from pydantic import ValidationError

from api import db
from api.models import ReplayControl, ReplayRange
from api.prices import TOPIC
from api.replay_worker import open_consumer

log = logging.getLogger("pulsetrader.replay")

MAX_REPLAYS = 3                 # each keeps about half a processor busy at 5x
MINUTE = timedelta(minutes=1)
PRESENT_MS = 10_000             # a replay this close to the present has caught up
BEHIND_SECONDS = 0.5
WORKER = [sys.executable, "-m", "api.replay_worker"]

_running = 0


def available() -> ReplayRange | None:
    """The minutes that are still complete in Kafka. Blocks. None if there are none."""
    consumer = open_consumer()
    oldest_ms = 0
    try:
        topic = consumer.list_topics(TOPIC, timeout=5).topics[TOPIC]
        if topic.error:
            raise KafkaException(topic.error)
        for p in topic.partitions:
            low, high = consumer.get_watermark_offsets(TopicPartition(TOPIC, p), timeout=5)
            if low == high:
                continue
            consumer.assign([TopicPartition(TOPIC, p, low)])
            (first,) = consumer.consume(1, 5) or [None]
            if first is not None and not first.error():
                oldest_ms = max(oldest_ms, first.timestamp()[1])
    finally:
        consumer.close()
    if not oldest_ms:
        return None
    earliest = whole_minute(datetime.fromtimestamp(oldest_ms / 1000, timezone.utc)) + MINUTE
    newest = whole_minute(datetime.now(timezone.utc)) - MINUTE
    return ReplayRange(earliest=earliest, latest=newest) if earliest <= newest else None


def whole_minute(t: datetime) -> datetime:
    """Starting on a whole minute means every window replayed is a complete one."""
    return t.replace(second=0, microsecond=0)


class Playback:
    """Works out when each message is due."""

    def __init__(self, at_ms: int, speed: int, now: float) -> None:
        self._at, self._speed, self._now = at_ms, speed, now

    def wait(self, at_ms: int, now: float) -> float:
        """Seconds until this point of the replay."""
        due = self._now + (at_ms - self._at) / 1000 / self._speed
        if due < now - BEHIND_SECONDS:
            # Trades came late. Carry on from here instead of rushing to make up for it.
            self._at, self._now = at_ms, now
        return max(0.0, due - now)

    def set_speed(self, speed: int, now: float) -> None:
        self._at += round((now - self._now) * 1000 * self._speed)
        self._speed, self._now = speed, now


async def play(ws: WebSocket, conn, start: datetime, speed: int) -> None:
    """Run one replay until the viewer leaves or it reaches the present."""
    global _running
    await ws.accept()
    if _running >= MAX_REPLAYS:
        await ws.send_text(json.dumps({"error": "Too many replays are running. Try again later."}))
        await ws.close()
        return
    _running += 1
    try:
        await _play(ws, conn, whole_minute(start), speed)
    except (WebSocketDisconnect, RuntimeError):
        pass        # the viewer left, perhaps while a message was being sent
    finally:
        _running -= 1


async def _play(ws: WebSocket, conn, start: datetime, speed: int) -> None:
    start_ms = int(start.timestamp() * 1000)
    # Earlier windows prepare the detector, so that it raises the alerts it raised at the time.
    windows = await db.detector_windows(conn, start)
    worker = await asyncio.create_subprocess_exec(
        *WORKER, str(start_ms), stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
        limit=16 * 1024)        # with the pipe's own 64 kB, about 30 s of trading read ahead
    playback: Playback | None = None

    async def send() -> None:
        nonlocal playback
        worker.stdin.write(json.dumps(windows).encode())
        worker.stdin.close()
        async for line in worker.stdout:
            at, _, text = line.decode().partition(" ")
            now = time.monotonic()
            playback = playback or Playback(start_ms, speed, now)
            await asyncio.sleep(playback.wait(int(at), now))
            await ws.send_text(text)
            if int(at) >= time.time() * 1000 - PRESENT_MS:
                await ws.send_text('{"ended":true}')
                return
        if await worker.wait() != 0:
            log.error("the replay worker failed; its error is above")
            await ws.send_text(json.dumps({"error": "The replay failed. The API’s log says why."}))

    async def listen() -> None:
        nonlocal speed
        while True:
            try:
                speed = ReplayControl.model_validate_json(await ws.receive_text()).speed
            except ValidationError:
                continue
            if playback:
                playback.set_speed(speed, time.monotonic())

    tasks = [asyncio.create_task(send()), asyncio.create_task(listen())]
    try:
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        for task in done:
            task.result()
        await ws.close()
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if worker.returncode is None:
            worker.kill()
        await worker.communicate()      # reads to the end, which closes the pipe
