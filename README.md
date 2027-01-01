# PulseTrader

**Real-time financial market streaming pipeline with live risk metrics and anomaly detection.**

PulseTrader ingests simulated market trade events, processes them in real time with Apache Flink (windowed VWAP / volume / z-score aggregation + statistical anomaly detection), persists metrics to TimescaleDB, and streams live updates to a React dashboard over WebSocket. It mirrors the streaming-risk architecture used at trading and fintech firms — without a live brokerage API.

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

Full rationale lives in [`docs/`](docs/) (ADRs — added as each subsystem lands).

---

## Performance characteristics

> Measured, not asserted. Filled in once the pipeline is benchmarked end-to-end (Milestone 7).

| Metric | Target | Measured |
|---|---|---|
| Ingestion throughput | 10,000 events/sec | _TBD_ |
| End-to-end p99 latency | < 50 ms | _TBD_ |
| Anomaly alert-storm reduction (10s suppression) | — | _TBD_ |
| Dashboard range query (24h) | < 100 ms | _TBD_ |

---

## Quick start

```bash
make up         # start Kafka (KRaft), Schema Registry, TimescaleDB, Redis + create topics
make simulate   # start the market simulator
make api        # start FastAPI + WebSocket server
make dashboard  # start the React dev server, then open http://localhost:5173
```

`make help` lists every command. `make down` stops everything; `make reset` wipes data and restarts clean.

---

## Project structure

```
pulsetrader/
├── simulator/      Python market simulator (GBM prices, lognormal volume, anomaly injection)
├── flink_jobs/     Java 17 Flink jobs: normalizer, windowed aggregator, anomaly detector
├── api/            FastAPI + WebSocket server + TimescaleDB queries
├── dashboard/      React 19 + TypeScript dashboard (Recharts, D3, Zustand, Tailwind)
├── schemas/        Avro schemas (trade_event, processed_trade, anomaly_alert)
├── infra/          docker-compose, TimescaleDB init, Prometheus + Grafana config
├── tests/          pytest suites for simulator + stream logic
├── docs/           Architecture Decision Records
└── Makefile        reproducible dev workflow
```

---

## Build status

This repo is built milestone by milestone; each milestone is independently runnable.

- [x] **M1** — Infra foundation: docker-compose (Kafka KRaft, Schema Registry, TimescaleDB, Redis), Makefile, schema bootstrap *(verified: all healthy, 4 topics, hypertables + continuous aggregate)*
- [x] **M2** — Market simulator → `raw-trades` *(verified: ~9.5K events/sec single-process, 0 errors, Avro auto-registered)*
- [x] **M3** — Reference aggregator → TimescaleDB *(verified: 5s-window metrics + all 3 anomaly types land in both hypertables; detector calibration is a known TODO — see below)*
- [ ] **M4** — FastAPI + WebSocket + minimal dashboard (end-to-end slice)
- [ ] **M5** — Flink jobs (normalize / aggregate / detect) — authoritative stream path
- [ ] **M6** — Full dashboard panels + DLQ + suppression
- [ ] **M7** — Prometheus/Grafana, measured perf, ADRs, tests

> **Known TODO (M3 dev detector):** the Python reference detector over-fires PRICE_SPIKE/VOLUME_SURGE on natural micro-noise (EWMA per-trade z-score with too small a variance estimate). The authoritative fix — window-level z-scores with a variance floor — lands in the Flink detector (M5). The reference aggregator (`pipeline/`) exists to de-risk the DB path and power the early dashboard, not to be the production detector.

---

## Tech stack

| Layer | Technology |
|---|---|
| Message broker | Apache Kafka 3.6 (KRaft) |
| Schema registry | Confluent Schema Registry (Avro) |
| Stream processor | Apache Flink 1.18 (Java 17) |
| Time-series DB | TimescaleDB (PostgreSQL 16) |
| Cache / state | Redis 7 |
| Simulator | Python 3.12 + NumPy |
| API | FastAPI + WebSocket (asyncio) |
| Frontend | React 19 + TypeScript, Recharts, D3, Zustand, Tailwind |
| Observability | Prometheus + Grafana |
| Infra | Docker Compose + Makefile |

---

*Built by Vatsal Patel · github.com/vatsalp2008/PulseTrader*
