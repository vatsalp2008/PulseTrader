"""Prometheus metrics: the health report in a form that can be graphed and alerted on.

Values are read from the newest report when Prometheus asks, so nothing here can
go stale on its own: if reports stop, the metrics disappear.
"""
from __future__ import annotations

import time
from collections.abc import Callable, Iterator

from prometheus_client import CollectorRegistry, Histogram
from prometheus_client.core import GaugeMetricFamily as Gauge
from prometheus_client.core import HistogramMetricFamily

from api.models import Health, Metric
from api.prices import PriceDelays

MAX_REPORT_AGE_SECONDS = 30.0
DELAY_BUCKETS = (0.5, 0.75, 1, 1.25, 1.5, 1.75, 2, 2.25, 2.5, 3, 3.5, 4, 5, 6, 8, 10, 15, 30, 60, 120, 300)
PRICE_DELAY_BUCKETS_MS = (5, 10, 15, 20, 25, 30, 35, 40, 45, 50, 60, 80, 100, 150, 250, 500, 1000, 5000, 30_000)


class DelayHistogram:
    """Same measurement as DelayTracker, kept as a histogram for Prometheus."""

    def __init__(self, registry: CollectorRegistry) -> None:
        self._histogram = Histogram(
            "pulsetrader_delay_seconds",
            "From the end of a 1s window until it was sent to dashboards",
            buckets=DELAY_BUCKETS, registry=registry,
        )

    def observe(self, rows: list[Metric]) -> None:
        now = time.time()
        for r in rows:
            if r.window_size == "1s":
                self._histogram.observe(max(0.0, now - r.time.timestamp() - 1))


class PriceDelayCollector:
    """PriceDelays' counts as a histogram."""

    def __init__(self, delays: PriceDelays) -> None:
        self._delays = delays

    def collect(self) -> Iterator[HistogramMetricFamily]:
        counts = sorted(self._delays.total.copy().items())
        buckets, below, i = [], 0, 0
        for limit in PRICE_DELAY_BUCKETS_MS:
            while i < len(counts) and counts[i][0] <= limit:
                below += counts[i][1]
                i += 1
            buckets.append((str(limit / 1000), below))
        buckets.append(("+Inf", sum(n for _, n in counts)))
        family = HistogramMetricFamily(
            "pulsetrader_price_delay_seconds", "From a trade entering Kafka until its price was sent to dashboards")
        family.add_metric([], buckets, sum(ms * n for ms, n in counts) / 1000)
        yield family


class ReportCollector:
    def __init__(self, newest_report: Callable[[], Health | None]) -> None:
        self._newest_report = newest_report

    def collect(self) -> Iterator[Gauge]:
        report = self._newest_report()
        pipeline = report and report.pipeline
        if not pipeline or time.time() - pipeline.time.timestamp() > MAX_REPORT_AGE_SECONDS:
            return

        def gauge(name: str, text: str, samples: dict[str, float | None], label: str | None = None) -> Gauge:
            family = Gauge(f"pulsetrader_{name}", text, labels=[label] if label else [])
            for key, value in samples.items():
                if value is not None:
                    family.add_metric([key] if label else [], value)
            return family

        newest = report.last_metric_time
        yield gauge("newest_window_timestamp_seconds", "Start of the newest 1s window in the database",
                    {"": newest.timestamp() if newest else None})
        yield gauge("ingest_trades_per_second", "Trades arriving in raw-trades",
                    {"": pipeline.ingest_per_second})
        yield gauge("dashboard_connections", "Open market-data WebSockets", {"": report.connected_clients})

        stages = pipeline.stages
        # An unknown stage is left out: Flink being unreachable is its own problem.
        yield gauge("stage_running", "1 if the stage is saving its progress",
                    {s.name: float(s.state == "running") for s in stages if s.state != "unknown"}, "stage")
        yield gauge("stage_waiting_trades", "Trades in Kafka the stage hasn't confirmed",
                    {s.name: s.waiting for s in stages}, "stage")
        yield gauge("stage_behind_seconds", "The same, in seconds of incoming trades",
                    {s.name: s.seconds_behind for s in stages}, "stage")
        yield gauge("stage_trades_per_second", "Trades the stage is processing",
                    {s.name: s.trades_per_second for s in stages}, "stage")
        if pipeline.rejected:
            yield gauge("rejected_past_hour", "Messages sent to the dead-letter queue in the past hour",
                        pipeline.rejected.by_reason, "reason")
