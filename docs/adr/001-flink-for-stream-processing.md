# 001: Process the stream with Apache Flink

**Status:** accepted

## Context

About 10,000 trades a second must be validated, grouped into 1-second, 5-second and 1-minute windows, and checked for anomalies. Trades can arrive late, and a crash must not lose or double-count any.

Throughput alone doesn't call for a stream processor. The first version was a single Python process, and it kept up with the full load. What it couldn't do was recover: after a restart it had lost its open windows, so the seconds around the restart were undercounted.

## Options

- **Plain consumers (Python or Java).** Simple, and enough for the load. We would have to build state, checkpoints, event time and recovery ourselves.
- **Spark Structured Streaming.** Mature, with exactly-once support. Its default engine works in micro-batches, which adds the batch interval to every result.
- **Apache Flink.** Handles each record as it arrives. Event time, keyed state and checkpoints are core features, and its Kafka sink can take part in them.

## Decision

Flink, with three separate jobs in Java 17: normalizer, aggregator and detector. Each can be upgraded or fail without stopping the others, and Kafka holds the trades in between.

The version is 1.20, the long-term support release of the 1.x line.

## Consequences

- Killing the worker, or the whole cluster, loses and duplicates nothing ([004](004-exactly-once-processing.md)).
- There is a lot of spare capacity: after a 2.5-minute stop, the jobs cleared 1.6 million waiting trades in about 24 seconds while new ones kept arriving. That is about 74,000 trades a second, over seven times the live rate. Toward the end it slowed to about 41,000, because only the busiest partition was left and a partition is read by one task.
- It is the heaviest part of the system: two JVMs, about 3 GB of memory, and its own way of deploying and upgrading.
- This setup has one job manager and no standby. If it dies, someone has to run `make jobs`.
- We didn't benchmark Spark. This choice rests on how the two are designed, not on a measurement.
- The Python version remains (`make aggregate`) as a lighter alternative and a second implementation to test against. Both detectors must raise the same 60 alerts on the same 4,800 recorded windows.
