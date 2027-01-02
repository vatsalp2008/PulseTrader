# 005: Use event time, and wait 2 seconds for late trades

**Status:** accepted, and extended by [009](009-show-prices-early.md): metrics no longer wait the 2 seconds, but are corrected during them

## Context

A window can be based on when a trade happened (event time) or when it was processed. With processing time, replaying a backlog after an outage would squeeze minutes of trades into a few seconds and report a false surge.

With event time, something has to decide when a window is complete. Waiting longer catches more late trades but delays every result.

## Decision

Event time everywhere, with windows closing 2 seconds after the newest trade seen in each partition. Partitions that are silent for 15 seconds stop holding the clock back.

## Consequences

- **Replays give the same answer as live processing.** Recounting 2.9 million trades from a catch-up period matched all 2,400 stored windows.
- **The dashboard was about 4 seconds behind** (median 3.6 s, 99% under 4.3 s), and 2 of them were this wait. [009](009-show-prices-early.md) is how that was reduced. Alerts still wait.
- **Trades later than 2 seconds are dropped,** and counted in Grafana. The simulator normally sends everything in order, and can be told to send some late.

Two things were harder than expected:

- **Order within a partition has to survive every step.** The normalizer first re-partitioned trades by symbol. While catching up it read some partitions faster than others, mixed them, and Flink then dropped 1.8 million trades (15%) as late. It now writes each trade to the partition number it came from.
- **Empty partitions stop the clock.** Eight symbols hash to only five of the eight partitions. Without the idle timeout, the three empty ones would hold back every window forever. The cost is that results take about 15 seconds to resume after a restart.
