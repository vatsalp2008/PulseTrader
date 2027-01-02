# Architecture decision records

Why PulseTrader is built the way it is, including what each choice cost and where the first attempt was wrong.

| | Decision |
|---|---|
| [001](001-flink-for-stream-processing.md) | Process the stream with Apache Flink |
| [002](002-timescaledb-for-metrics.md) | Store metrics in TimescaleDB |
| [003](003-avro-and-schema-registry.md) | Use Avro with a schema registry |
| [004](004-exactly-once-processing.md) | Process every trade exactly once |
| [005](005-event-time-and-late-trades.md) | Use event time, and wait 2 seconds for late trades |
| [006](006-alert-suppression.md) | Alert once for each anomaly |
| [007](007-dead-letter-queue.md) | Send rejected messages to a dead-letter queue |
| [008](008-detector-state-in-flink.md) | Keep detector baselines in Flink, not Redis |
| [009](009-show-prices-early.md) | Show prices early, and settle results later |
| [010](010-replay-from-kafka.md) | Replay past trades from Kafka |

Numbers come from one laptop running everything in Docker, with one Kafka broker and one Flink worker. Each record says how to reproduce its figures where there is a command for it.
