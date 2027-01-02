"""The pipeline health report: rates, lag, delays, rejects, and partial outages."""
import asyncio
import json
import time
from pathlib import Path

import httpx
import pytest

from api import health
from api.health import DelayTracker, HealthMonitor, Rates, RejectedTail, flink_jobs, stages
from api.prices import PriceDelays
from simulator.bad_messages import messages
from tests.test_live import T0, row

NORMALIZER, AGGREGATOR = "pulsetrader-normalizer", "pulsetrader-aggregator"


def test_rates_cover_the_recent_window_only():
    rates = Rates()
    assert rates.update({"a": 0}, now=0) == {}
    assert rates.update({"a": 500}, now=5) == {"a": 100}
    for t in range(10, 65, 5):
        latest = rates.update({"a": 500 + (t - 5) * 10}, now=t)
    assert latest == {"a": 10}


def test_rates_start_over_when_a_topic_is_recreated():
    rates = Rates()
    rates.update({"a": 1000}, now=0)
    assert rates.update({"a": 10}, now=5) == {}
    assert rates.update({"a": 60}, now=10) == {"a": 10}


def test_delay_percentiles_use_recent_one_second_windows():
    delays = DelayTracker()
    end = T0.timestamp() + 1
    delays.observe([row(0)], now=end + 900)                      # forgotten by the end
    for i in range(100):
        delays.observe([row(1000)], now=end + 1000 + 3 + i / 100)
    delays.observe([row(1000).model_copy(update={"window_size": "1m"})], now=end + 1900)
    got = delays.summary(now=end + 1250)
    assert (got.p50, got.p95, got.p99, got.windows) == (3.5, 3.95, 3.99, 100)
    assert delays.summary(now=end + 9999) is None


def kafka(**changes):
    return {
        "rates": {"raw-trades": 10_000.0, NORMALIZER: 9_900.0}, "waiting": {NORMALIZER: 5_000},
        "python_running": False,
    } | changes


def test_stage_lag_is_also_given_in_seconds():
    """Against the pipeline's input, even where a stage's own input has slowed down."""
    lag = kafka(rates={"raw-trades": 10_000.0, "processed-trades": 10.0}, waiting={NORMALIZER: 5_000, AGGREGATOR: 20_000})
    first, second, third = stages(lag, None)
    assert (first.waiting, first.seconds_behind) == (5_000, 0.5)
    assert (second.waiting, second.seconds_behind) == (20_000, 2)
    assert (third.waiting, third.seconds_behind) == (None, None)


def test_flinks_rate_is_used_when_given():
    first, *_ = stages(kafka(), {"trade-normalizer": {"state": "running", "trades_per_second": 9_800.0}})
    assert (first.waiting, first.trades_per_second) == (5_000, 9_800)


def test_missing_job_is_stopped_but_unreachable_flink_is_unknown():
    running = {"trade-normalizer": {"state": "running"}}
    assert [s.state for s in stages(kafka(), running)] == ["running", "stopped", "stopped"]
    assert {s.state for s in stages(kafka(), None)} == {"unknown"}


def test_python_aggregator_replaces_the_flink_stages_when_it_is_the_one_running():
    python = kafka(python_running=True)
    assert [s.name for s in stages(python, None)] == ["Python aggregator"]
    assert len(stages(python, {"trade-normalizer": {"state": "running"}})) == 4


def letter(minutes_ago, reason="INVALID_PRICE", now=1_000_000_000):
    return {
        "reason": reason, "detail": "price -1.0", "rejected_at": int((now - minutes_ago * 60) * 1000),
        "source_topic": "raw-trades", "source_partition": 3, "source_offset": 42,
    }


def test_rejects_are_counted_by_reason_for_an_hour():
    tail = RejectedTail()
    for minutes, reason in ((61, "UNDECODABLE"), (59, "UNDECODABLE"), (2, "INVALID_PRICE"), (1, "INVALID_PRICE")):
        tail.add(letter(minutes, reason))
    got = tail.summary(now=1_000_000_000)
    assert (got.past_hour, got.by_reason) == (3, {"INVALID_PRICE": 2, "UNDECODABLE": 1})
    assert len(got.latest) == 3
    assert got.latest[0].time > got.latest[-1].time
    assert got.latest[0].source == "raw-trades partition 3, offset 42"


def flink(running_tasks, saved_seconds_ago=1, changed_seconds_ago=600):
    def ago(seconds):
        return int((time.time() - seconds) * 1000)

    job = {"jid": "a", "name": "trade-normalizer", "state": "RUNNING", "end-time": -1,
           "start-time": 2, "last-modification": ago(changed_seconds_ago), "tasks": {"running": running_tasks, "total": 2}}
    old = job | {"jid": "old", "state": "CANCELED", "end-time": 1, "start-time": 1}
    answers = {
        "/jobs/overview": {"jobs": [job, old, job | {"name": "someone-elses-job"}]},
        "/jobs/a": {"vertices": [{"id": "sink", "name": "Sink"}, {"id": "v", "name": "Source: raw-trades -> x"}]},
        "/jobs/a/vertices/v/subtasks/metrics": [
            {"id": "Source__raw-trades.numRecordsInPerSecond", "sum": 9800.5},
        ],
        "/jobs/a/checkpoints": {"latest": {"completed": {"latest_ack_timestamp": ago(saved_seconds_ago)}}},
        "/jobs/a/metrics": [{"id": "numRestarts", "value": "3"}],
    }
    return httpx.AsyncClient(base_url="http://flink", transport=httpx.MockTransport(
        lambda request: httpx.Response(200, json=answers[request.url.path])))


@pytest.mark.parametrize("case, state, rate", [
    ({"running_tasks": 2}, "running", 9800.5),
    ({"running_tasks": 0}, "starting", 0),
    # A dead worker: Flink still says RUNNING and repeats the last rate.
    ({"running_tasks": 2, "saved_seconds_ago": 30}, "stalled", 0),
    # Just restarted: its first checkpoint is still to come.
    ({"running_tasks": 2, "saved_seconds_ago": 30, "changed_seconds_ago": 2}, "running", 9800.5),
])
async def test_job_state_is_judged_by_its_tasks_and_checkpoints(case, state, rate):
    (job,) = (await flink_jobs(flink(**case))).values()
    assert (job["state"], job["trades_per_second"], job["restarts"]) == (state, rate, 3)
    assert job["checkpoint_age_seconds"] == pytest.approx(case.get("saved_seconds_ago", 1), abs=0.5)


async def test_report_survives_kafka_and_flink_being_down(monkeypatch):
    monkeypatch.setattr(health, "FLINK", "http://127.0.0.1:1")

    def down():
        raise ConnectionError("down")

    monitor = HealthMonitor(DelayTracker(), PriceDelays())
    monkeypatch.setattr(monitor._kafka, "read", down)
    monkeypatch.setattr(monitor._rejected, "read", down)
    published = asyncio.Queue()
    task = asyncio.create_task(monitor.run(published.put, poll_seconds=0))
    for _ in range(2):
        report = await asyncio.wait_for(published.get(), 5)
    task.cancel()
    assert {s.state for s in report.stages} == {"unknown"}
    assert (report.rejected, report.ingest_per_second, report.delay) == (None, None, None)


def test_bad_messages_cover_every_reject_reason():
    schemas = Path(__file__).parent.parent / "schemas"
    reasons = json.loads((schemas / "dead_letter.avsc").read_text())["fields"][0]["type"]["symbols"]
    sent = messages(json.loads((schemas / "trade_event.avsc").read_text()), 1, 0)
    assert {reason for reason, _ in sent} == set(reasons)
