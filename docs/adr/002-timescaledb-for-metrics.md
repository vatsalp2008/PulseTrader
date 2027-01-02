# 002: Store metrics in TimescaleDB

**Status:** accepted

## Context

The pipeline writes about 10 rows a second: one per symbol for each 1-second, 5-second and 1-minute window, plus alerts. The dashboard reads recent ranges by symbol. Writes can be repeated after a failure, so storing the same window twice must be harmless.

## Options

- **InfluxDB.** Built for time series, but with its own query tools and weaker support for joining metrics with alerts.
- **Plain PostgreSQL.** Everything needed except automatic partitioning, retention and rollups.
- **TimescaleDB.** PostgreSQL plus those three.

## Decision

TimescaleDB, with two hypertables (`trade_metrics`, `anomaly_events`), a 7-day retention policy on metrics and a 5-minute continuous aggregate. Unique keys on both tables turn every write into an upsert.

## Consequences

Measured with `make bench-queries` on 24 hours of data (841,224 rows), one client, warm cache:

| Query | Median | 95% |
|---|---|---|
| Dashboard, slowest of its four queries | 8.0 ms | 10.4 ms |
| 24h chart, plain table without an index | 23.2 ms | 27.1 ms |
| 24h chart, plain table with an index | 13.4 ms | 15.6 ms |
| 24h chart, hypertable | 5.0 ms | 6.3 ms |
| 24h chart, continuous aggregate | 1.1 ms | 1.5 ms |

- The rollup makes a 24-hour chart about 20 times faster than a plain table. But at this size plain PostgreSQL would also have been fast enough. The stronger reasons are retention, rollups and standard SQL without extra services.
- **The large saving is in what gets stored, not in where.** The simplest design has no stream processing: store every trade, and add them up when someone opens a chart. The same benchmark does that in plain PostgreSQL:

  | One symbol's chart | Median | 95% |
  |---|---|---|
  | 10 minutes of trades (6 million, 0.4 GB) | 0.2 s | 0.3 s |
  | 30 minutes (18 million, 1.1 GB) | 0.5 s | 0.7 s |
  | 1 hour (36 million, 2.2 GB) | 1.3 s | 3.5 s |
  | **1 hour, from the stored 5-second windows** | 3 ms | 4 ms |

  The time grows with the number of trades. A day of them would be about 50 GB, which this machine has no room to test. An index on symbol and time didn't help: each symbol is an eighth of the table.
- The gap should widen with more history, since the rollup reads 288 rows a day per symbol however much raw data there is. We haven't measured that.
- The dashboard shows an hour at most, so nothing uses the rollup yet.
- Its `avg_vwap` is a plain average of 5-second VWAPs, not weighted by volume. A true 5-minute VWAP would need the weighted sums.
