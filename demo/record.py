"""Record the live dashboard during a failure test, for the online demo.

    make demo-record      (about 4 minutes; needs the simulator, jobs and API running)

Saves everything the API sends a dashboard, with timing, to
dashboard/src/demo/public/recording.json. Meanwhile it runs the failure test
(tests/chaos.py), and saves nothing unless that test passes. The demo also shows
the hour before the recording, so leave the pipeline running for an hour first.
"""
from __future__ import annotations

import asyncio
import json
import time
from collections.abc import Callable
from datetime import datetime, timezone
from pathlib import Path
from urllib.request import urlopen

import websockets

from tests import chaos

API = "localhost:18000"
OUTPUT = Path(__file__).parent.parent / "dashboard/src/demo/public/recording.json"
SECONDS_BEFORE = 40
SECONDS_AFTER = 75
# The API sends prices up to 100 times a second. This is plenty to look live.
PRICE_GAP_SECONDS = 0.2
# Metrics are stored as rows in this order, which is a third of the size.
COLUMNS = ["time", "symbol", "window_size", "vwap", "trade_count", "volume", "buy_ratio", "avg_price"]


def get(path: str):
    with urlopen(f"http://{API}{path}", timeout=10) as response:
        return json.load(response)


def rows(metrics: list[dict]) -> list[list]:
    return [[m[c] for c in COLUMNS] for m in metrics]


async def record(scenario: Callable[[Callable[[str], None]], chaos.Result]) -> dict:
    received: list[tuple[float, dict]] = []
    steps: list[tuple[float, str]] = []

    async def listen(channel: str) -> None:
        kept = 0.0
        async with websockets.connect(f"ws://{API}/ws/{channel}", max_size=None) as socket:
            async for text in socket:
                now = time.time()
                if channel == "prices" and now - kept < PRICE_GAP_SECONDS:
                    continue
                kept = now
                data = json.loads(text)
                received.append((now, {channel: rows(data) if channel == "metrics" else data}))

    listeners = [asyncio.create_task(listen(c)) for c in ("prices", "metrics", "anomalies", "health")]
    await asyncio.sleep(2)

    # Read after the sockets open, so nothing falls between the two.
    history = {
        "symbols": get("/api/symbols"),
        "metrics": rows(get("/api/metrics?window=1h") + get("/api/metrics?window=5m") + get("/api/volume?since=1h")),
        "anomalies": get("/api/anomalies?since=1h"),
        "health": get("/api/health"),
    }
    start = time.time()

    await asyncio.sleep(SECONDS_BEFORE)
    result = await asyncio.to_thread(scenario, lambda step: steps.append((time.time(), step)))
    await asyncio.sleep(max(0, steps[-1][0] + SECONDS_AFTER - time.time()))
    end = time.time()

    for listener in listeners:
        if listener.done():
            raise SystemExit(f"FAILED: lost the connection to the API ({listener.exception()})")
        listener.cancel()
    if not result.passed:
        raise SystemExit(f"FAILED: the failure test found problems, so nothing was saved: {result.problems}")

    def at(when: float) -> int:
        return round((when - start) * 1000)

    return {
        "started": datetime.fromtimestamp(start, timezone.utc).isoformat(timespec="milliseconds"),
        "length": at(end),
        "check": {"trades": result.trades, "windows": result.windows, "malformed": result.malformed},
        "steps": [{"at": 0, "step": "normal"}] + [{"at": at(when), "step": step} for when, step in steps],
        "columns": COLUMNS,
        **history,
        "messages": [{"at": at(when), **message} for when, message in received if when >= start],
    }


def save(recording: dict, path: Path = OUTPUT) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(recording, separators=(",", ":")) + "\n")
    print(f"saved {recording['length'] / 1000:.0f}s, {path.stat().st_size / 1e6:.1f} MB, to {path}")


if __name__ == "__main__":
    save(asyncio.run(record(chaos.run)))
