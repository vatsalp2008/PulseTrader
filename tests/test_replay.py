"""Replay: reading up to a point in time, calculating again, and sending on time."""
import json
import sys
import time
from datetime import datetime, timedelta, timezone

import pytest
from confluent_kafka import KafkaError
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from api import replay
from api.main import app
from api.replay import Playback
from api.replay_worker import Partition, ReplayError, frames
from pipeline.aggregator import Aggregator

MINUTE = 1_700_000_040_000      # a whole one


class Message:
    def __init__(self, entered=0, trade=None, error=None):
        self._entered, self._trade, self._error = entered, trade, error

    def timestamp(self):
        return (1, self._entered)

    def value(self):
        return self._trade

    def error(self):
        return None if self._error is None else KafkaError(self._error)


END = Message(error=KafkaError._PARTITION_EOF)


class FakeConsumer:
    """Gives a batch to each call for one message, and nothing to the call for the rest."""

    def __init__(self, *batches):
        self.batches = list(batches)

    def consume(self, count, _timeout):
        return self.batches.pop(0) if self.batches and count == 1 else []


def partition(*batches):
    return Partition(FakeConsumer(*batches), decode=lambda trade: trade)


def trade(ms, symbol="AAPL", price=100.0, quantity=10):
    return {"symbol": symbol, "timestamp": MINUTE + ms, "price": price, "quantity": quantity, "side": "BUY"}


def entering(*trades, after=1):
    return [Message(t["timestamp"] + after, t) for t in trades]


def read(part, ms):
    return [t["timestamp"] - MINUTE for t, _ in part.until(MINUTE + ms)]


def test_partition_stops_at_the_time_and_carries_on_from_there():
    part = partition(entering(trade(0), trade(50)), entering(trade(120), trade(250)), [END])
    assert read(part, 100) == [0, 50]
    assert read(part, 200) == [120]
    assert read(part, 300) == [250]


def test_partition_waits_for_trades_unless_it_is_at_the_end():
    part = partition(entering(trade(0)), [END], [], entering(trade(10)), [END])
    assert read(part, 100) == [0]
    assert read(part, 100) == [10]
    with pytest.raises(ReplayError, match="isn’t answering"):
        read(partition(entering(trade(0))), 100)


def test_partition_says_when_the_trades_are_deleted():
    with pytest.raises(ReplayError, match="deleted"):
        read(partition([Message(error=KafkaError._AUTO_OFFSET_RESET)]), 100)


def run(part, seconds, prepare=()):
    """Every message of a replay this long, with its time in ms from the start."""
    got = []
    for at, text in frames(MINUTE, [part], list(prepare)):
        got.append((at - MINUTE, json.loads(text)))
        if at >= MINUTE + seconds * 1000:
            return got


def test_frames_give_the_same_windows_as_the_live_calculation():
    trades = [trade(ms, price=100 + ms / 10_000, quantity=1 + ms % 7) for ms in range(0, 63_000, 20)]
    got = run(partition(entering(*trades), [END]), 63)
    live = Aggregator()
    for t in trades:
        live.process(t)
    wanted, _ = live.flush()
    windows = [w for _, m in got for w in m.get("metrics", [])]
    assert len(windows) == len(wanted) == 60 + 12 + 1       # 1s, 5s and 1m
    assert sorted((w["window_size"], w["time"], w["vwap"], w["volume"]) for w in windows) == sorted(
        (size, t.isoformat().replace("+00:00", "Z"), vwap, volume) for t, _, size, vwap, _, volume, *_ in wanted)


def test_frames_show_prices_at_once_and_windows_when_they_are_final():
    got = run(partition(entering(*(trade(ms) for ms in range(0, 5_000, 10))), [END]), 4)
    assert got[0][1]["prices"] == {"entered": MINUTE + 91, "prices": {"AAPL": 100.0}}
    assert next(at for at, m in got if "metrics" in m) == 3_100      # 1s window + 2s for late trades


def test_trade_from_before_the_start_is_left_out():
    late = Message(MINUTE + 5, trade(-300, price=1.0))
    got = run(partition([late, *entering(*(trade(ms) for ms in range(10, 4_000, 10)))], [END]), 3.5)
    windows = [w for _, m in got for w in m.get("metrics", [])]
    assert [(w["trade_count"], w["avg_price"]) for w in windows] == [(99, 100.0)]


def test_detector_is_prepared_by_the_windows_before():
    def spike():
        return partition(entering(*(trade(ms, price=150.0) for ms in range(0, 4_000, 10))), [END])

    earlier = [("AAPL", MINUTE - s * 1000, 100, 1000, 100 * 100.0) for s in range(60, 0, -1)]
    alerts = [a["alert_type"] for _, m in run(spike(), 4, earlier) for a in m.get("anomalies", [])]
    assert alerts == ["PRICE_SPIKE"]
    assert not any("anomalies" in m for _, m in run(spike(), 4))


def test_symbol_that_falls_silent_is_finished_on_the_replays_clock():
    began = time.monotonic()
    got = run(partition(entering(trade(0)), [END]), 8)
    assert [w["trade_count"] for _, m in got for w in m.get("metrics", []) if w["window_size"] == "1s"] == [1]
    assert time.monotonic() - began < 2


def test_playback_speed_and_changing_it():
    clock = Playback(0, 2, now=100.0)
    assert clock.wait(1000, now=100.0) == 0.5
    clock.set_speed(5, now=100.5)                   # at 1000 now
    assert clock.wait(2000, now=100.5) == pytest.approx(0.2)


def test_playback_does_not_rush_after_falling_behind():
    clock = Playback(0, 1, now=100.0)
    assert clock.wait(1000, now=110.0) == 0         # nine seconds late
    assert clock.wait(2000, now=110.0) == 1.0


@pytest.fixture
def viewer(monkeypatch):
    """Connects to a replay whose worker is a short script."""
    async def no_windows(_db, _before):
        return []

    monkeypatch.setattr(replay.db, "detector_windows", no_windows)
    app.state.pool = None
    client = TestClient(app)        # without `with`, so the live feeds don't start

    def connect(script, start=None, speed=1):
        monkeypatch.setattr(replay, "WORKER", [sys.executable, "-c", "import sys, time; at = int(sys.argv[1])\n" + script])
        start = start or datetime.now(timezone.utc) - timedelta(minutes=5)
        return client.websocket_connect(f"/ws/replay?start={start:%Y-%m-%dT%H:%M:%SZ}&speed={speed}")

    return connect


def leave(ws):
    """Close, and wait for the handler to finish. The test client would cancel it."""
    ws.close()
    deadline = time.monotonic() + 5
    while replay._running and time.monotonic() < deadline:
        time.sleep(0.01)
    assert replay._running == 0


def test_replay_starts_on_the_minute_and_changes_speed(viewer):
    script = """
for i in range(1, 2000): print(at + i * 100, '{"at":%d}' % (at + i * 100), flush=True)
"""
    start = datetime.now(timezone.utc) - timedelta(minutes=5)
    with viewer(script, start) as ws:
        first = json.loads(ws.receive_text())["at"]
        assert first == int(start.replace(second=0, microsecond=0).timestamp() * 1000) + 100
        began = time.monotonic()
        for _ in range(5):
            ws.receive_text()
        assert time.monotonic() - began == pytest.approx(0.5, abs=0.15)
        ws.send_text('{"speed": 99}')               # ignored
        ws.send_text('{"speed": 5}')
        ws.receive_text()
        began = time.monotonic()
        for _ in range(25):
            ws.receive_text()
        assert time.monotonic() - began == pytest.approx(0.5, abs=0.15)
        leave(ws)


def test_worker_stops_when_the_viewer_leaves(viewer):
    with viewer("print(at, '{}', flush=True); time.sleep(60)") as ws:
        ws.receive_text()
        assert replay._running == 1
        leave(ws)


def test_replay_ends_at_the_present(viewer):
    now = datetime.now(timezone.utc)
    with viewer("print(at, '{\"at\":1}', flush=True); time.sleep(60)", now + timedelta(minutes=1)) as ws:
        assert json.loads(ws.receive_text()) == {"at": 1}
        assert json.loads(ws.receive_text()) == {"ended": True}
        with pytest.raises(WebSocketDisconnect):
            ws.receive_text()


def test_replay_reports_problems(viewer):
    with viewer("print(at, '{\"error\":\"gone\"}', flush=True)") as ws:
        assert json.loads(ws.receive_text()) == {"error": "gone"}
        with pytest.raises(WebSocketDisconnect):
            ws.receive_text()
    with viewer("sys.exit(1)") as ws:
        assert "failed" in json.loads(ws.receive_text())["error"]


def test_only_a_few_replays_run_at_once(viewer, monkeypatch):
    monkeypatch.setattr(replay, "_running", replay.MAX_REPLAYS)
    with viewer("") as ws:
        assert "Too many" in json.loads(ws.receive_text())["error"]


def test_speed_and_start_are_checked(viewer):
    with pytest.raises(WebSocketDisconnect), viewer("", speed=3) as ws:
        ws.receive_text()
