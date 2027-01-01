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

Measured with `make bench-queries` on 24 hours of data (841,208 rows), one client, warm cache:

| Query | Median | 95% |
|---|---|---|
| Dashboard, slowest of its four queries | 9.7 ms | 12.6 ms |
| 24h chart, plain table without an index | 30.3 ms | 50.5 ms |
| 24h chart, plain table with an index | 17.1 ms | 30.9 ms |
| 24h chart, hypertable | 7.7 ms | 17.2 ms |
| 24h chart, continuous aggregate | 2.4 ms | 5.1 ms |

- The rollup makes a 24-hour chart about 13 times faster than a plain table. But at this size plain PostgreSQL would also have been fast enough. The stronger reasons are retention, rollups and standard SQL without extra services.
- The gap should widen with more history, since the rollup reads 288 rows a day per symbol however much raw data there is. We haven't measured that.
- The dashboard shows an hour at most, so nothing uses the rollup yet.
- Its `avg_vwap` is a plain average of 5-second VWAPs, not weighted by volume. A true 5-minute VWAP would need the weighted sums.
