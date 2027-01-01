"""Pipeline health: how each stage is doing, how far behind it is, and what was
rejected.

Every source is read separately. If Flink or Kafka can't be reached, only its
part of the report goes blank.
"""
from __future__ import annotations

import asyncio
import io
import json
import logging
import math
import os
import struct
import time
from collections import Counter, deque
from datetime import datetime, timezone

import httpx
from confluent_kafka import Consumer, KafkaException, TopicPartition
from confluent_kafka import ConsumerGroupState, ConsumerGroupTopicPartitions, IsolationLevel
from confluent_kafka.admin import AdminClient, OffsetSpec
from confluent_kafka.schema_registry import SchemaRegistryClient
from fastavro import parse_schema, schemaless_reader

from api.models import Delay, Health, Metric, Pipeline, Rejected, RejectedMessage, Stage

log = logging.getLogger("pulsetrader.health")

KAFKA = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
SCHEMA_REGISTRY = os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081")
FLINK = os.getenv("FLINK_URL", "http://localhost:18082")

POLL_SECONDS = 5.0
STALE_AFTER_SECONDS = 15.0
STALLED_AFTER_SECONDS = 15.0   # jobs save their progress at least every 5s
RATE_WINDOW_SECONDS = 30.0
DELAY_WINDOW_SECONDS = 300.0
KAFKA_TIMEOUT = 4.0

RAW, PROCESSED, DEAD_LETTERS = "raw-trades", "processed-trades", "dead-letter-queue"
# Flink job name -> (what people call it, topic it reads, consumer group)
JOBS = {
    "trade-normalizer": ("Normalizer", RAW, "pulsetrader-normalizer"),
    "windowed-aggregator": ("Aggregator", PROCESSED, "pulsetrader-aggregator"),
    "anomaly-detector": ("Detector", PROCESSED, "pulsetrader-detector"),
}
PYTHON = ("Python aggregator", RAW, "pulsetrader-reference-aggregator")


class DelayTracker:
    """Time from the end of each 1s window until this API could send it out."""

    def __init__(self) -> None:
        self._delays: deque[tuple[float, float]] = deque()

    def observe(self, rows: list[Metric], now: float | None = None) -> None:
        now = time.time() if now is None else now
        self._delays.extend(
            (now, now - r.time.timestamp() - 1) for r in rows if r.window_size == "1s"
        )

    def summary(self, now: float | None = None) -> Delay | None:
        now = time.time() if now is None else now
        while self._delays and self._delays[0][0] < now - DELAY_WINDOW_SECONDS:
            self._delays.popleft()
        if not self._delays:
            return None
        ordered = sorted(d for _, d in self._delays)

        def at(q: float) -> float:
            return round(ordered[min(len(ordered) - 1, int(len(ordered) * q))], 2)

        return Delay(p50=at(0.5), p95=at(0.95), p99=at(0.99), windows=len(ordered))


class Rates:
    """Turns growing totals into per-second rates over the last half minute."""

    def __init__(self) -> None:
        self._samples: deque[tuple[float, dict[str, int]]] = deque()

    def update(self, totals: dict[str, int], now: float | None = None) -> dict[str, float]:
        now = time.monotonic() if now is None else now
        # A total that shrank means the topic was recreated: start over.
        if self._samples and any(
            totals.get(k, v) < v for k, v in self._samples[-1][1].items()
        ):
            self._samples.clear()
        self._samples.append((now, totals))
        while len(self._samples) > 2 and self._samples[1][0] <= now - RATE_WINDOW_SECONDS:
            self._samples.popleft()
        then, before = self._samples[0]
        if now <= then:
            return {}
        return {k: (v - before[k]) / (now - then) for k, v in totals.items() if k in before}


class KafkaProgress:
    """End of each topic, and how far each consumer group has confirmed."""

    def __init__(self) -> None:
        self._admin = AdminClient({"bootstrap.servers": KAFKA})
        self._rates = Rates()

    def read(self) -> dict:
        topics = self._admin.list_topics(timeout=KAFKA_TIMEOUT).topics
        partitions = [
            TopicPartition(t, p) for t in (RAW, PROCESSED) if t in topics
            for p in topics[t].partitions
        ]
        futures = self._admin.list_offsets(
            {tp: OffsetSpec.latest() for tp in partitions},
            isolation_level=IsolationLevel.READ_COMMITTED, request_timeout=KAFKA_TIMEOUT,
        )
        ends = {(tp.topic, tp.partition): f.result().offset for tp, f in futures.items()}

        committed: dict[str, int] = {}
        waiting: dict[str, int] = {}
        for _, topic, group in (*JOBS.values(), PYTHON):
            request = [ConsumerGroupTopicPartitions(group)]
            (future,) = self._admin.list_consumer_group_offsets(
                request, request_timeout=KAFKA_TIMEOUT).values()
            offsets = {
                (tp.topic, tp.partition): tp.offset
                for tp in future.result().topic_partitions if tp.topic == topic and tp.offset >= 0
            }
            if offsets:
                committed[group] = sum(offsets.values())
                waiting[group] = sum(max(0, ends[k] - o) for k, o in offsets.items() if k in ends)

        (python,) = self._admin.describe_consumer_groups(
            [PYTHON[2]], request_timeout=KAFKA_TIMEOUT).values()
        totals = {t: sum(o for (topic, _), o in ends.items() if topic == t) for t in (RAW, PROCESSED)}
        return {
            "rates": self._rates.update(totals | committed),
            "waiting": waiting,
            "python_running": python.result().state == ConsumerGroupState.STABLE,
        }


class RejectedTail:
    """Follows the dead-letter queue and keeps the past hour's counts."""

    KEEP_LATEST = 5

    def __init__(self) -> None:
        self._consumer: Consumer | None = None
        self._registry = SchemaRegistryClient({"url": SCHEMA_REGISTRY})
        self._schemas: dict[int, dict] = {}
        self._counts: Counter[tuple[int, str]] = Counter()   # (minute, reason)
        self._latest: deque[RejectedMessage] = deque(maxlen=self.KEEP_LATEST)

    def read(self) -> Rejected:
        if self._consumer is None:
            self._consumer = self._open()
        for _ in range(20):    # bounded, so a flood can't hold up the report
            messages = self._consumer.consume(1000, timeout=0.2)
            for m in messages:
                if m.error():
                    raise KafkaException(m.error())
                self.add(self._decode(m.value()))
            if not messages:
                break
        return self.summary()

    def add(self, letter: dict) -> None:
        self._counts[letter["rejected_at"] // 60_000, letter["reason"]] += 1
        self._latest.append(RejectedMessage(
            time=datetime.fromtimestamp(letter["rejected_at"] / 1000, timezone.utc),
            reason=letter["reason"], detail=letter["detail"],
            source=f"{letter['source_topic']} partition {letter['source_partition']}, "
                   f"offset {letter['source_offset']}",
        ))

    def summary(self, now: float | None = None) -> Rejected:
        oldest = int((time.time() if now is None else now) // 60) - 60
        by_reason: Counter[str] = Counter()
        for (minute, reason), n in list(self._counts.items()):
            if minute <= oldest:
                del self._counts[minute, reason]
            else:
                by_reason[reason] += n
        latest = [m for m in reversed(self._latest) if m.time.timestamp() // 60 > oldest]
        return Rejected(past_hour=by_reason.total(), by_reason=dict(by_reason.most_common()), latest=latest)

    def close(self) -> None:
        if self._consumer is not None:
            self._consumer.close()

    def _open(self) -> Consumer:
        consumer = Consumer({
            "bootstrap.servers": KAFKA,
            "group.id": "pulsetrader-api",     # required, but nothing is committed
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            "isolation.level": "read_committed",
        })
        try:
            topic = consumer.list_topics(DEAD_LETTERS, timeout=KAFKA_TIMEOUT).topics[DEAD_LETTERS]
            if topic.error:
                raise KafkaException(topic.error)
            hour_ago = int((time.time() - 3600) * 1000)
            consumer.assign(consumer.offsets_for_times(
                [TopicPartition(DEAD_LETTERS, p, hour_ago) for p in topic.partitions],
                timeout=KAFKA_TIMEOUT,
            ))
        except Exception:
            consumer.close()
            raise
        return consumer

    def _decode(self, value: bytes) -> dict:
        (schema_id,) = struct.unpack(">I", value[1:5])
        if schema_id not in self._schemas:
            self._schemas[schema_id] = parse_schema(
                json.loads(self._registry.get_schema(schema_id).schema_str))
        return schemaless_reader(io.BytesIO(value[5:]), self._schemas[schema_id])


async def flink_jobs(http: httpx.AsyncClient) -> dict[str, dict]:
    """State of each of our jobs that Flink knows about."""

    async def get(path: str):
        response = await http.get(path)
        response.raise_for_status()
        return response.json()

    newest: dict[str, dict] = {}
    for job in (await get("/jobs/overview"))["jobs"]:
        if job["name"] in JOBS and job["end-time"] == -1:
            if job["start-time"] > newest.get(job["name"], {}).get("start-time", -1):
                newest[job["name"]] = job

    async def read_rate(job: dict) -> float | None:
        """Trades read per second."""
        topic = JOBS[job["name"]][1]
        vertices = (await get(f"/jobs/{job['jid']}"))["vertices"]
        source = next(v["id"] for v in vertices if v["name"].startswith(f"Source: {topic}"))
        found = await get(f"/jobs/{job['jid']}/vertices/{source}/subtasks/metrics"
                          f"?get=Source__{topic}.numRecordsInPerSecond&agg=sum")
        return found[0]["sum"] if found and math.isfinite(found[0]["sum"]) else None

    async def describe(job: dict) -> dict:
        checkpoints, metrics, rate = await asyncio.gather(
            get(f"/jobs/{job['jid']}/checkpoints"),
            get(f"/jobs/{job['jid']}/metrics?get=numRestarts"),
            read_rate(job),
        )
        last = (checkpoints.get("latest") or {}).get("completed")
        saved = last["latest_ack_timestamp"] if last else 0
        now = time.time() * 1000
        tasks = job["tasks"]
        if job["state"] != "RUNNING" or tasks["running"] < tasks["total"]:
            # Flink calls a job RUNNING before its tasks have anywhere to run.
            state = "starting"
        elif now - max(saved, job["last-modification"]) > STALLED_AFTER_SECONDS * 1000:
            # Flink needs about 50s to notice a dead worker. Until then it reports
            # the job as running and repeats its last metrics.
            state = "stalled"
        else:
            state = "running"
        return {
            "state": state,
            "restarts": int(metrics[0]["value"]) if metrics else None,
            "checkpoint_age_seconds": max(0.0, (now - saved) / 1000) if last else None,
            # An average over the past minute. Steadier than one from offsets,
            # which move only at checkpoints.
            "trades_per_second": rate if state == "running" else 0.0,
        }

    described = await asyncio.gather(*(describe(j) for j in newest.values()))
    return dict(zip(newest, described))


def stages(kafka: dict | None, flink: dict[str, dict] | None) -> list[Stage]:
    """One row per stage. Shows the Python aggregator only while it is in use."""
    kafka = kafka or {"rates": {}, "waiting": {}, "python_running": False}

    def stage(name: str, topic: str, group: str, **known) -> Stage:
        waiting = kafka["waiting"].get(group)
        # Every stage handles the same trades, so measure all of them against the
        # pipeline's input. A stage's own input slows down when the one before it does.
        arriving = kafka["rates"].get(RAW)
        return Stage(**{
            "name": name, "reads": topic, "waiting": waiting,
            "trades_per_second": kafka["rates"].get(group),
            "seconds_behind": waiting / arriving if waiting is not None and arriving else None,
        } | known)

    result = []
    if kafka["python_running"]:
        result.append(stage(*PYTHON, state="running"))
    if flink or not kafka["python_running"]:
        missing = {"state": "unknown"} if flink is None else {"state": "stopped", "trades_per_second": 0.0}
        result += [stage(*about, **(flink or {}).get(job, missing)) for job, about in JOBS.items()]
    return result


def report(freshness: dict, pipeline: Pipeline | None, clients: int) -> Health:
    age = freshness["data_age_seconds"]
    status = "no_data" if age is None else "stale" if age > STALE_AFTER_SECONDS else "ok"
    if status != "ok":
        # The query's rate describes the past, not now.
        freshness = freshness | {"trades_per_second": 0.0}
    return Health(status=status, connected_clients=clients, pipeline=pipeline, **freshness)


class HealthMonitor:
    """Collects a report every few seconds and publishes it."""

    def __init__(self, delays: DelayTracker) -> None:
        self.pipeline: Pipeline | None = None
        self._delays = delays
        self._kafka = KafkaProgress()
        self._rejected = RejectedTail()
        self._failing: set[str] = set()

    async def run(self, publish, poll_seconds: float = POLL_SECONDS) -> None:
        async with httpx.AsyncClient(base_url=FLINK, timeout=3) as http:
            try:
                while True:
                    kafka, flink, rejected = await asyncio.gather(
                        self._attempt("Kafka", asyncio.to_thread(self._kafka.read)),
                        self._attempt("Flink", flink_jobs(http)),
                        self._attempt("dead-letter queue", asyncio.to_thread(self._rejected.read)),
                    )
                    self.pipeline = Pipeline(
                        time=datetime.now(timezone.utc),
                        ingest_per_second=kafka["rates"].get(RAW) if kafka else None,
                        stages=stages(kafka, flink),
                        rejected=rejected,
                        delay=self._delays.summary(),
                    )
                    await self._attempt("health report", publish(self.pipeline))
                    await asyncio.sleep(poll_seconds)
            finally:
                self._rejected.close()

    async def _attempt(self, what: str, work):
        """The result, or None. Logs when something breaks or recovers, not every time."""
        try:
            result = await work
        except Exception as error:
            if what not in self._failing:
                self._failing.add(what)
                log.warning("can't read %s: %s", what, error or type(error).__name__)
            return None
        if what in self._failing:
            self._failing.discard(what)
            log.warning("%s is readable again", what)
        return result
