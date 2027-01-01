# PulseTrader

**Real-time financial market streaming pipeline with live risk metrics and anomaly detection.**

PulseTrader ingests simulated market trade events, processes them in real time with Apache Flink (windowed VWAP / volume / z-score aggregation + statistical anomaly detection), persists metrics to TimescaleDB, and streams live updates to a React dashboard over WebSocket. It mirrors the streaming-risk architecture used at trading and fintech firms — without a live brokerage API.

![Dashboard showing live prices, a VWAP chart with anomaly markers, and the anomaly feed](docs/dashboard.png)

---

## Architecture

The diagram shows the full design. The volume heatmap and health panel are not built yet; see [Build status](#build-status).

```
[Market Simulator]              Python · GBM price model · ~10K events/sec
      │  (Avro via Schema Registry)
      ▼
[Apache Kafka]  (KRaft mode)    raw-trades · processed-trades · anomaly-alerts · dead-letter-queue
      │
      ▼
[Apache Flink — Java 17]
  ├── Trade Normalizer        validate · enrich (notional) · route invalid → DLQ
  ├── Windowed Aggregator     1s / 5s / 1m tumbling windows → VWAP, count, buy/sell ratio, z-scores
  └── Anomaly Detector        price spike (>3σ) · volume surge (>2.5σ) · trade velocity burst
      │
      ├──▶ [TimescaleDB]      hypertables: trade_metrics, anomaly_events (+ continuous aggregate)
      │
      └──▶ [FastAPI + WebSocket]  fans out live updates
                 ▼
           [React Dashboard]  price ticker · VWAP chart · volume heatmap · anomaly feed · health panel
```

---

## Key engineering decisions

- **Kafka in KRaft mode** (no Zookeeper) — fewer moving parts, current Kafka 3.6+ default.
- **Java 17 Flink DataStream API** — true record-at-a-time streaming, exactly-once via checkpointing + Kafka transactions, rich event-time windowing with watermarks.
- **Avro + Schema Registry from day one** — enforced producer/consumer contracts, backward-compatible schema evolution, compact binary encoding.
- **TimescaleDB over a generic TSDB** — SQL + hypertables + continuous aggregates for fast dashboard range queries and anomaly-correlation joins.

Full write-ups (ADRs) are planned for M7.

---

## Performance characteristics

> Measured, not asserted. Filled in once the pipeline is benchmarked end-to-end (Milestone 7).

| Metric | Target | Measured |
|---|---|---|
| Ingestion throughput | 10,000 events/sec | ~9,500 events/sec (one simulator process, one aggregator, on a laptop) |
| End-to-end p99 latency | < 50 ms | 4.1 s, from the end of a 1s window to the WebSocket client (median 4.0 s, 472 windows); see [why](#stream-processing) |
| Anomaly alert-storm reduction (10s suppression) | — | _TBD_ |
| Dashboard range query (24h) | < 100 ms | _TBD_ |

---

## Quick start

You need Docker, Node 22.12+ and, for the tests, [uv](https://docs.astral.sh/uv/).

```bash
make up         # start Kafka (KRaft), Schema Registry, TimescaleDB, Redis + create topics
make simulate   # start the market simulator
make jobs       # build and deploy the Flink jobs (the first build takes a few minutes)
make api        # start the FastAPI + WebSocket server on http://localhost:18000
make dashboard  # start the dashboard, then open http://localhost:15173
```

`simulate` and `api` run in the background and then follow their logs; Ctrl-C stops following, not the service.

Run `make jobs` again after changing job code (it upgrades in place from a savepoint) or after `make down` (it resumes from the last checkpoint). The Flink UI is at http://localhost:18082. `make aggregate` runs a lighter Python version of the same processing, without Flink.

`make help` lists every command. `make down` stops everything; `make reset` wipes data and restarts clean. `make test` runs all tests.

---

## Project structure

```
pulsetrader/
├── simulator/      Python market simulator (GBM prices, lognormal volume, anomaly injection)
├── flink_jobs/     Java 17 Flink jobs: normalizer, windowed aggregator, anomaly detector
├── pipeline/       Python reference aggregator: windowed metrics + anomaly detection
├── api/            FastAPI + WebSocket server + TimescaleDB queries
├── dashboard/      React 19 + TypeScript dashboard (Recharts, Zustand, Tailwind)
├── schemas/        Avro schemas (trade_event, processed_trade, anomaly_alert, dead_letter)
├── infra/          docker-compose, TimescaleDB init, Prometheus + Grafana config
├── tests/          pytest suites for the aggregator, detector, and API
├── docs/           Screenshot; Architecture Decision Records to come (M7)
└── Makefile        reproducible dev workflow
```

---

## Build status

This repo is built milestone by milestone; each milestone is independently runnable.

- [x] **M1** — Infra foundation: docker-compose (Kafka KRaft, Schema Registry, TimescaleDB, Redis), Makefile, schema bootstrap *(verified: all healthy, 4 topics, hypertables + continuous aggregate)*
- [x] **M2** — Market simulator → `raw-trades` *(verified: ~9.5K events/sec single-process, 0 errors, Avro auto-registered)*
- [x] **M3** — Reference aggregator → TimescaleDB *(verified: 1s and 5s metrics, all 3 anomaly types, one row per window across restarts)*
- [x] **M4** — FastAPI + WebSocket + minimal dashboard *(verified: simulator to browser, live updates resume by themselves after an API or aggregator restart with no duplicate or missing windows)*
- [x] **M5** — Flink jobs (normalize / aggregate / detect) *(verified: killing the worker, deleting the whole Flink cluster and replacing its job manager mid-stream lost and duplicated 0 of 1,340,500 trades; stored windows matched a recount of the raw trades; all 84 malformed messages reached the dead-letter queue)*
- [ ] **M6** — Full dashboard panels + DLQ + suppression
- [ ] **M7** — Prometheus/Grafana, measured perf, ADRs, tests

### Anomaly detection

The detector scores each symbol's 1-second windows against its recent history. An earlier version scored single trades, which at ~1,000 trades/sec per symbol raised about 98 alerts a minute from ordinary noise.

`make detector-eval` runs the simulator's market model offline and compares alerts with the anomalies it injected. Over 354 simulated minutes at 10,000 trades/sec, using random seeds not used for tuning:

| Anomaly | Injected | Caught |
|---|---|---|
| Price spike | 344 | 98% |
| Trade velocity | 332 | 99% |
| Volume surge | 360 | 99% |

That came with 0.05 false alerts a minute. These results are for simulated anomalies, which are larger and cleaner than real market events.

The detector exists twice: in Python (`pipeline/`, quick to experiment with) and in Java (`flink_jobs/`, the production path). Both test suites check the same 4,800 recorded windows and must raise the same 60 alerts.

### Stream processing

| Job | Reads | Writes | Guarantee |
|---|---|---|---|
| Trade normalizer | `raw-trades` | `processed-trades`, `dead-letter-queue` | Exactly once (Kafka transactions, 1s checkpoints) |
| Windowed aggregator | `processed-trades` | `trade_metrics`: 1s, 5s and 1m windows | Effectively once (upsert, one row per window) |
| Anomaly detector | `processed-trades` | `anomaly-alerts`, `anomaly_events` | Exactly once to Kafka, effectively once to the database |

- **Order is kept per partition.** The normalizer writes each trade to the partition number it came from. Re-partitioning by symbol mixed fast and slow partitions while catching up, and Flink then dropped 15% of the trades as late.
- **Bad messages don't stop the pipeline.** Anything that can't be decoded or fails validation goes to `dead-letter-queue` with a reason, its source offset and the original bytes. An unreachable Schema Registry does stop the job, since the message may be fine, and Flink retries.
- **Detector memory lives in Flink state, not Redis.** It is checkpointed together with the Kafka offsets, so after a crash it matches the trades being replayed.
- **Recovery.** If the worker dies, the jobs resume by themselves once it is back. If the job manager dies, run `make jobs`: this single-node setup has no standby, so the new one doesn't know about the jobs until they are redeployed from their checkpoints. Either way, results resume about 15s after the jobs do and then catch up.
- **Latency has a floor.** Results wait 2s for late trades, plus up to 1s for the normalizer's transaction to commit and up to 1s for the API's next database read. The original 50 ms target can't be met with that wait.

---

## Tech stack

| Layer | Technology |
|---|---|
| Message broker | Apache Kafka 3.6 (KRaft) |
| Schema registry | Confluent Schema Registry (Avro) |
| Stream processor | Apache Flink 1.20 LTS (Java 17) |
| Time-series DB | TimescaleDB (PostgreSQL 16) |
| Cache | Redis 7 (running, not used yet) |
| Simulator | Python 3.12 + NumPy |
| API | FastAPI + WebSocket (asyncio) |
| Frontend | React 19 + TypeScript, Recharts, D3, Zustand, Tailwind |
| Observability | Prometheus + Grafana |
| Infra | Docker Compose + Makefile |

---

*Built by Vatsal Patel · github.com/vatsalp2008/PulseTrader*
