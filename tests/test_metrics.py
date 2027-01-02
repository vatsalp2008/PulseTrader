"""What Prometheus is told."""
import time
from datetime import datetime, timedelta, timezone

from prometheus_client import CollectorRegistry

from api.metrics import DelayHistogram, PriceDelayCollector, ReportCollector
from api.models import Health, Pipeline, Rejected, Stage
from api.prices import PriceDelays
from tests.test_live import row


def report(age_seconds=0, **changes):
    pipeline = {
        "time": datetime.now(timezone.utc) - timedelta(seconds=age_seconds), "ingest_per_second": 10_000,
        "stages": [
            Stage(name="Normalizer", reads="raw-trades", state="running", waiting=50, seconds_behind=0.5),
            Stage(name="Detector", reads="processed-trades", state="stalled"),
        ],
        "rejected": Rejected(past_hour=3, by_reason={"INVALID_PRICE": 3}, latest=[]), "delay": None,
    } | changes
    return Health(
        status="ok", last_metric_time=datetime.fromtimestamp(1000, timezone.utc), data_age_seconds=4,
        trades_per_second=1, connected_clients=2, pipeline=Pipeline(**pipeline),
    )


def metrics(health):
    registry = CollectorRegistry()
    registry.register(ReportCollector(lambda: health))
    return lambda name, **labels: registry.get_sample_value(f"pulsetrader_{name}", labels)


def test_report_becomes_metrics():
    value = metrics(report())
    assert value("newest_window_timestamp_seconds") == 1000
    assert value("ingest_trades_per_second") == 10_000
    assert value("stage_running", stage="Normalizer") == 1
    assert value("stage_running", stage="Detector") == 0
    assert value("stage_waiting_trades", stage="Normalizer") == 50
    assert value("stage_waiting_trades", stage="Detector") is None      # not known, so not 0
    assert value("rejected_past_hour", reason="INVALID_PRICE") == 3


def test_unreachable_sources_are_left_out():
    stages = [Stage(name="Normalizer", reads="raw-trades", state="unknown")]
    value = metrics(report(stages=stages, rejected=None, ingest_per_second=None))
    assert value("stage_running", stage="Normalizer") is None
    assert value("ingest_trades_per_second") is None


def test_an_old_report_is_not_repeated_forever():
    assert metrics(report(age_seconds=60))("ingest_trades_per_second") is None
    assert metrics(None)("ingest_trades_per_second") is None


def test_delay_histogram_counts_one_second_windows():
    registry = CollectorRegistry()
    ended_4s_ago = datetime.fromtimestamp(time.time() - 5, timezone.utc)
    window = row(0).model_copy(update={"time": ended_4s_ago})
    DelayHistogram(registry).observe([window, window.model_copy(update={"window_size": "1m"})])
    assert registry.get_sample_value("pulsetrader_delay_seconds_count") == 1
    assert registry.get_sample_value("pulsetrader_delay_seconds_bucket", {"le": "3.5"}) == 0
    assert registry.get_sample_value("pulsetrader_delay_seconds_bucket", {"le": "5.0"}) == 1


def test_price_delays_become_a_histogram():
    registry, delays = CollectorRegistry(), PriceDelays()
    registry.register(PriceDelayCollector(delays))
    delays.observe([1_000_000 - ms for ms in (4, 12, 12, 70)], now=1_000)
    value = lambda name, **labels: registry.get_sample_value(f"pulsetrader_price_delay_seconds_{name}", labels)
    assert [value("bucket", le=le) for le in ("0.005", "0.015", "0.06", "0.08")] == [1, 3, 3, 4]
    assert value("count") == 4
    assert value("sum") == 0.098
