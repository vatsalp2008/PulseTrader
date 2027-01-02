# 004: Process every trade exactly once

**Status:** accepted

## Context

A lost trade makes volume and VWAP wrong, and so does one counted twice. Workers will crash. After a crash Flink rewinds to its last checkpoint and replays from there, so anything already written since then would be written again.

## Options

- **At least once, and accept duplicates.** Simplest and fastest, but every restart leaves wrong numbers behind.
- **At least once, and remove duplicates by `event_id` downstream.** Needs a large store of recent ids in every consumer.
- **Kafka transactions tied to Flink checkpoints.** Output becomes visible only when the checkpoint that covers it completes.

## Decision

Between Kafka topics, transactions: the normalizer and the detector commit with each checkpoint, and readers use `read_committed`. Into the database, at-least-once writes with upserts on a unique key, because repeating an upsert changes nothing. The simulator's producer is idempotent, so its own retries don't add duplicates.

The normalizer checkpoints every second and the other jobs every five. Its interval is part of the delay users see, and with almost no state its checkpoints are cheap (typically about 10 ms).

## Consequences

`make chaos` kills the worker under load and accounts for every trade by id:

- 410,000 trades sent, 0 lost, 0 duplicated. All 328 windows stored matched a recount of the raw trades.
- As a control, the same check run without `read_committed` found 5,009 duplicates in 420,000 trades. Those are what the transactions hide.

What it took to get there:

- **Checkpoints must outlive the cluster.** By default Flink deletes a job's checkpoints when the job is cancelled or its cluster shuts down. After losing the whole cluster, our jobs fell back to an older savepoint and processed about 19 seconds of trades twice. Checkpoints are now retained, and `make jobs` always resumes from the newest one.
- **Recovery has a time limit.** Kafka forgets idle transaction ids, and a job can't resume from state that mentions a forgotten one. Ids are kept for 48 hours, and state older than 24 hours is never used.
- **Transactions add delay.** Trades wait for the next checkpoint, up to a second.
- **It depends on Kafka keeping what it confirmed.** Kafka confirms writes before they reach the disk, and counts on other brokers having copies. This setup has one broker. When Docker's virtual machine crashed, Kafka lost its last 14 seconds or so, including its record of an open transaction. Flink's checkpoint then asked for a transaction Kafka didn't know, and the one left open in the topic held back every later trade. `make jobs-fresh` ends such transactions and starts from the newest trade. Three brokers, with each write confirmed by two, would prevent the loss.

"Exactly once" describes the results, not the work: after a failure trades are processed again, but only one outcome becomes visible.
