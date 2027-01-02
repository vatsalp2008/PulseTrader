"""The live feed: overlap handling, fan-out, and surviving outages."""
import asyncio
import json
from datetime import datetime, timedelta, timezone

import pytest

from api.live import CLIENT_QUEUE_SIZE, OVERLAP, Channel, NewRows, tail
from api.models import Metric

T0 = datetime(2026, 1, 1, tzinfo=timezone.utc)


def row(second, symbol="AAPL", trades=1):
    return Metric(
        time=T0 + timedelta(seconds=second), symbol=symbol, window_size="1s", vwap=1.0,
        trade_count=trades, volume=1, buy_ratio=0.5, avg_price=1.0,
    )


def key(r):
    return (r.time, r.symbol, r.window_size)


def test_overlapping_reads_yield_each_row_once():
    new = NewRows(key)
    assert new.take([row(1), row(2)]) == ([row(1), row(2)], [])
    assert new.take([row(1), row(2), row(3)]) == ([row(3)], [])


def test_row_that_appears_late_is_still_delivered():
    new = NewRows(key)
    new.take([row(1), row(3)])
    assert new.take([row(1), row(2), row(3)]) == ([row(2)], [])


def test_corrected_row_is_delivered_again_once():
    new = NewRows(key)
    new.take([row(1), row(2)])
    assert new.take([row(1, trades=5), row(2)]) == ([], [row(1, trades=5)])
    assert new.take([row(1, trades=5), row(2)]) == ([], [])


def test_memory_is_bounded_by_the_overlap():
    new = NewRows(key)
    for s in range(1000):
        new.take([row(i) for i in range(max(0, s - 29), s + 1)])
    assert len(new._seen) == 30


def test_slow_client_is_dropped_without_affecting_others():
    channel = Channel()
    slow, healthy = channel.join(), channel.join()
    for i in range(CLIENT_QUEUE_SIZE + 1):
        channel.publish(str(i))
        healthy.queue.get_nowait()
    assert slow.too_slow.is_set()
    assert not healthy.too_slow.is_set()
    assert len(channel) == 1


def test_latest_only_client_that_falls_behind_gets_the_newest():
    channel = Channel(latest_only=True)
    client = channel.join()
    for i in range(100):
        channel.publish(str(i))
    assert client.queue.get_nowait() == "99"
    assert client.queue.empty() and not client.too_slow.is_set()


@pytest.fixture
def run_tail():
    tasks = []

    def start(fetch, channel):
        tasks.append(asyncio.create_task(tail(fetch, key, channel, poll_seconds=0)))

    yield start
    for task in tasks:
        task.cancel()


async def test_tail_sends_new_rows_but_not_history(run_tail):
    table = [row(1)]
    channel = Channel()
    client = channel.join()
    reads = 0

    async def fetch(since):
        nonlocal reads
        reads += 1
        if reads == 2:
            table.append(row(2))
        return list(table)

    run_tail(fetch, channel)
    sent = json.loads(await asyncio.wait_for(client.queue.get(), 1))
    assert [r["time"] for r in sent] == ["2026-01-01T00:00:02Z"]
    assert client.queue.empty()


async def test_only_the_first_version_of_a_window_counts_towards_the_delay():
    channel, counted = Channel(), []
    client = channel.join()
    reads = iter([[], [row(1)], [row(1, trades=2)]])

    async def fetch(since):
        return next(reads, [])

    task = asyncio.create_task(tail(fetch, key, channel, poll_seconds=0, on_new=counted.extend))
    sent = [json.loads(await asyncio.wait_for(client.queue.get(), 1))[0]["trade_count"] for _ in range(2)]
    task.cancel()
    assert sent == [1, 2]
    assert counted == [row(1)]


async def test_tail_recovers_from_a_database_outage(run_tail):
    channel = Channel()
    client = channel.join()
    reads = iter([[row(1)], ConnectionError("down"), ConnectionError("down"), [row(1), row(2)]])

    async def fetch(since):
        result = next(reads, [])
        if isinstance(result, Exception):
            raise result
        return result

    run_tail(fetch, channel)
    sent = json.loads(await asyncio.wait_for(client.queue.get(), 1))
    assert len(sent) == 1


async def test_windows_written_late_after_a_long_outage_are_still_sent(run_tail):
    """Flink can need 40s to recover. What it then writes is older than the overlap."""
    now = int((datetime.now(timezone.utc) - T0).total_seconds())
    written = [row(now)]
    channel = Channel()
    client = channel.join()
    sinces = []

    async def fetch(since):
        sinces.append(since)
        if len(sinces) == 3:
            written.extend(row(now + s) for s in range(1, 100))   # 100s of windows at once
        return [r for r in written if r.time > since]

    run_tail(fetch, channel)
    first = json.loads(await asyncio.wait_for(client.queue.get(), 1))
    assert len(first) == 99
    await asyncio.sleep(0.01)
    assert client.queue.empty()            # and only once
    assert sinces == sorted(sinces)        # never re-reads rows it has forgotten
    assert sinces[-1] == row(now + 99).time - OVERLAP
