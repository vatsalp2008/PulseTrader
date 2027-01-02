# PulseTrader

[![Tests](https://github.com/vatsalp2008/PulseTrader/actions/workflows/tests.yml/badge.svg)](https://github.com/vatsalp2008/PulseTrader/actions/workflows/tests.yml)

**Real-time financial market streaming pipeline with live risk metrics and anomaly detection.**

PulseTrader ingests simulated market trade events, processes them in real time with Apache Flink (windowed VWAP / volume / z-score aggregation + statistical anomaly detection), persists metrics to TimescaleDB, and streams live updates to a React dashboard over WebSocket. It mirrors the streaming-risk architecture used at trading and fintech firms — without a live brokerage API.

**[Open the demo](https://vatsalp2008.github.io/PulseTrader/)**: a recorded session, replayed in the real dashboard. It includes a Flink worker being killed and recovering.

![Dashboard showing live prices, a VWAP chart with anomaly markers, a volume heatmap, the anomaly feed and pipeline health](docs/dashboard.png)

---

## Architecture

```
[Market Simulator]              Python · GBM price model · ~10K events/sec
      │  (Avro via Schema Registry)
      ▼
[Apache Kafka]  (KRaft mode)    raw-trades · processed-trades · anomaly-alerts · dead-letter-queue
      │
      ▼
[Apache Flink — Java 17]
  ├── Trade Normalizer        validate · enrich (notional) · route invalid → DLQ
  ├── Windowed Aggregator     1s / 5s / 1m tumbling windows → VWAP, volume, count, buy/sell ratio
  └── Anomaly Detector        price spike (>3σ) · volume surge (>2.5σ) · trade velocity burst
      │
      ├──▶ [TimescaleDB]      hypertables: trade_metrics, anomaly_events (+ continuous aggregate)
      │
      └──▶ [FastAPI + WebSocket]  live prices straight from Kafka · results and alerts from TimescaleDB
                 ▼
           [React Dashboard]  price ticker · VWAP chart · volume heatmap · anomaly feed · health panel

[Prometheus + Grafana]        collects metrics from Flink and the API · alert rules · dashboard
```

---

## Key engineering decisions

- **Kafka in KRaft mode** (no Zookeeper) — fewer moving parts, current Kafka 3.6+ default.
- **Java 17 Flink DataStream API** — true record-at-a-time streaming, exactly-once via checkpointing + Kafka transactions, rich event-time windowing with watermarks.
- **Avro + Schema Registry from day one** — enforced producer/consumer contracts, backward-compatible schema evolution, compact binary encoding.
- **TimescaleDB over a generic TSDB** — SQL + hypertables + continuous aggregates for fast dashboard range queries and anomaly-correlation joins.

The [architecture decision records](docs/adr/README.md) explain these and seven more, with measurements, what each one cost, and what went wrong on the way.

---

## Performance characteristics

Everything ran on one laptop in Docker: one Kafka broker, one Flink worker.

| Metric | Target | Measured |
|---|---|---|
| Ingestion throughput | 10,000 trades/s | 10,000 trades/s, sustained by one simulator process |
| Spare capacity | — | ~74,000 trades/s while clearing a backlog of 1.6 million trades |
| Trades lost or duplicated when a worker is killed | 0 | 0 of 410,000 (`make chaos`) |
| Live price delay, p99 | < 50 ms | 36 ms from a trade entering Kafka until the API sends its price, 39 ms until it is on screen. [How](docs/adr/009-show-prices-early.md) |
| Per-second results delay, p99 | — | 1 to 2 s from the end of a 1s window; it differs each time the jobs start (was 4.2 s). These wait for a Kafka transaction to commit |
| 24-hour chart query, p95 | < 100 ms | 2 ms from the continuous aggregate, 27 ms from a plain table (`make bench-queries`) |
| 1-hour chart query, p95 | — | 4 ms from the stored windows, 3.5 s adding up the 36 million trades on request |
| Repeat alerts removed | ~80% | 85%, leaving one alert for each anomaly. 60% for anomalies up to 5 s, which have little to repeat. [Why](docs/adr/006-alert-suppression.md) |
| Injected anomalies caught | ≥ 90% | 98%, with 0.05 false alerts a minute (`make backtest`) |

---

## Quick start

You need Docker, Node 22.12+ and, for the tests, [uv](https://docs.astral.sh/uv/).

```bash
make up         # start Kafka (KRaft), Schema Registry, TimescaleDB, Prometheus, Grafana + create topics
make simulate   # start the market simulator
make jobs       # build and deploy the Flink jobs (the first build takes a few minutes)
make api        # start the FastAPI + WebSocket server on http://localhost:18000
make dashboard  # start the dashboard, then open http://localhost:15173
```

`simulate` and `api` run in the background and then follow their logs; Ctrl-C stops following, not the service.

Run `make jobs` again after changing job code (it upgrades in place from a savepoint) or after `make down` (it resumes from the last checkpoint). If Docker itself crashed and the jobs can't resume, use `make jobs-fresh`. The Flink UI is at http://localhost:18082. `make aggregate` runs a lighter Python version of the same processing, without Flink.

`make bad-messages` sends a few malformed trades, which then show up under "Rejected" on the dashboard. `make chaos` kills the Flink worker under load and then accounts for every trade. `make help` lists every command. `make down` stops everything; `make reset` wipes data and restarts clean. `make test` runs all tests.

---

## Project structure

```
pulsetrader/
├── simulator/      Python market simulator (GBM prices, lognormal volume, anomaly injection)
├── flink_jobs/     Java 17 Flink jobs: normalizer, windowed aggregator, anomaly detector
├── pipeline/       Python reference aggregator, anomaly detector and backtest
├── api/            FastAPI + WebSocket server: live prices, TimescaleDB queries, replays and the health report
├── dashboard/      React 19 + TypeScript dashboard (Recharts, D3, Zustand, Tailwind)
├── schemas/        Avro schemas for every Kafka topic
├── infra/          docker-compose, TimescaleDB init, Prometheus + Grafana config
├── tests/          pytest suites for the Python services, and the failure test (make chaos)
├── benchmarks/     database query benchmark
├── demo/           records a session for the demo
├── docs/           architecture decision records and screenshots
└── Makefile        reproducible dev workflow
```

---

## Build status

This repo is built milestone by milestone; each milestone is independently runnable.

- [x] **M1** — Infra foundation: docker-compose (Kafka KRaft, Schema Registry, TimescaleDB), Makefile, schema bootstrap *(verified: all healthy, 4 topics, hypertables + continuous aggregate)*
- [x] **M2** — Market simulator → `raw-trades` *(verified: ~9.5K events/sec single-process, 0 errors, Avro auto-registered)*
- [x] **M3** — Reference aggregator → TimescaleDB *(verified: 1s and 5s metrics, all 3 anomaly types, one row per window across restarts)*
- [x] **M4** — FastAPI + WebSocket + minimal dashboard *(verified: simulator to browser, live updates resume by themselves after an API or aggregator restart with no duplicate or missing windows)*
- [x] **M5** — Flink jobs (normalize / aggregate / detect) *(verified: killing the worker, deleting the whole Flink cluster and replacing its job manager mid-stream lost and duplicated 0 of 1,340,500 trades; stored windows matched a recount of the raw trades; all 84 malformed messages reached the dead-letter queue)*
- [x] **M6** — Full dashboard: volume heatmap, pipeline health, dead-letter details, measured suppression *(verified: with a worker down for 45s, the panel showed every stage as stalled and open dashboards then caught up with no missing windows)*
- [x] **M7** — Prometheus + Grafana, measured performance, decision records, repeatable failure test *(verified: stopping the jobs fired the right alerts and they cleared after recovery; the failure test's own control run found the 5,009 duplicates that transactions hide)*
- [x] **After M7** — Live prices ahead of the results, backtesting, replay from Kafka, every test suite on GitHub *(verified: live prices within 50 ms at p99; the backtest raised all 54 alerts the live detector had raised in 48 minutes; replayed windows matched the stored ones)*

### Anomaly detection

The detector scores each symbol's 1-second windows against its recent history. An earlier version scored single trades, which at ~1,000 trades/sec per symbol raised about 98 alerts a minute from ordinary noise.

**Backtesting** means running the detector over past data to see what it catches and what it gets wrong. That needs an answer key, so the simulator reports each anomaly it injects to a topic of its own, `injected-anomalies`, which nothing in the pipeline reads.

- `make backtest` uses simulated data, hours of it in about 30 seconds. It compares thresholds on one set of random seeds and reports the result on another.
- `make backtest HISTORY=6h` uses what the running pipeline stored, scores the alerts it really raised, and checks that running the detector again raises the same ones.

On 348 simulated minutes at 10,000 trades/sec:

| Anomaly | Injected | Caught | False alerts |
|---|---|---|---|
| Price spike | 216 | 98% | 16 |
| Trade velocity | 246 | 98% | 0 |
| Volume surge | 234 | 97% | 2 |

13 of the 15 misses came within 10 seconds of another anomaly of the same kind in the same symbol, and so counted as part of it. These results are for simulated anomalies, which are larger and cleaner than real market events. [How the settings were chosen](docs/adr/006-alert-suppression.md)

The detector exists twice: in Python (`pipeline/detector.py`, quick to experiment with) and in Java (`flink_jobs/`, the production path). Both test suites check the same 4,800 recorded windows and must raise the same 72 alerts.

### Replay

**Replay…** on the dashboard goes back to a past minute and plays it again at 1×, 2× or 5×. The list marks the minutes that had alerts. Kafka still holds the last 15 to 25 minutes of trades, and a replay reads them again and works out every price, window and alert afresh, with the same code as the Python aggregator. The page says that it is not live, and returns to live when the replay reaches the present.

In two checks at 5×, all 4,208 replayed windows and all 7 alerts matched the stored ones, and live prices stayed under 50 ms meanwhile. [How it works](docs/adr/010-replay-from-kafka.md)

### Pipeline health

The dashboard's health panel (`/ws/health`, every 5s) shows each stage's status, throughput and consumer lag, the delay until prices and results reach the dashboard, and what was rejected and why.

- **A stage counts as running only if it is saving its progress.** Flink takes about 50s to notice a dead worker, and until then reports the job as running with its last known metrics. The panel calls a stage stalled once it hasn't completed a checkpoint for 15s.
- **Lag comes from Kafka, not from Flink,** because Flink's own figure freezes when a worker dies. Offsets are confirmed at checkpoints, so up to about 5s of lag is normal.
- **Each source is read separately.** If Flink or Kafka can't be reached, only its part of the panel goes blank.

### Monitoring

Grafana is at http://localhost:13000 (no login) and Prometheus at http://localhost:19090. Both accept connections from this machine only.

![Grafana dashboard with throughput, lag, delay, checkpoints, load and memory](docs/grafana.png)

Prometheus scrapes Flink directly, and the API's `/metrics` for what the health panel shows. Five alert rules cover a stopped stage, a growing backlog, stale data, an unreachable service and trades dropped as late. They are tested with `promtool` as part of `make test`. Alerts appear in Grafana and Prometheus but are not sent anywhere.

### Recorded demo

`make demo` shows the dashboard without the pipeline: Kafka, Flink and the database aren't needed. It replays what the API really sent during a run of the failure test, with the original timing, and says on the page that it is a recording. You can watch the worker being killed, results stopping, and the gap filling in after recovery.

The panels are the same code as the live dashboard; only the data source differs ([`replay.ts`](dashboard/src/demo/replay.ts)). `make demo-record` makes a new recording, and saves it only if the failure test passes. It is published to GitHub Pages whenever the dashboard changes on `main` ([workflow](.github/workflows/demo.yml)).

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
- **What it doesn't survive.** Kafka confirms a trade before it is on disk, and relies on other brokers for copies. With only one broker, a crash of the whole machine can lose the last seconds of trades. When Docker's virtual machine died here, Kafka lost about 14 seconds: the saved positions then pointed past the end of its topics, and a forgotten transaction held back everything after it. `make jobs-fresh` repairs both and starts from the newest trade. A real deployment would run three brokers.
- **Prices and results travel at different speeds.** The last price goes to the dashboard as soon as a trade is validated. Per-second results wait for their transaction to commit, and are corrected if trades arrive up to 2s late. [Why](docs/adr/009-show-prices-early.md)

---

## Tech stack

| Layer | Technology |
|---|---|
| Message broker | Apache Kafka 3.6 (KRaft) |
| Schema registry | Confluent Schema Registry (Avro) |
| Stream processor | Apache Flink 1.20 LTS (Java 17) |
| Time-series DB | TimescaleDB (PostgreSQL 16) |
| Simulator | Python 3.12 + NumPy |
| API | FastAPI + WebSocket (asyncio) |
| Frontend | React 19 + TypeScript, Recharts, D3, Zustand, Tailwind |
| Observability | Prometheus + Grafana |
| Infra | Docker Compose + Makefile |

---

*Built by Vatsal Patel · github.com/vatsalp2008/PulseTrader*
