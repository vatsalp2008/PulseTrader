# 009: Show prices early, and settle results later

**Status:** accepted. Adds to [005](005-event-time-and-late-trades.md).

## Context

The goal was 50 ms from a trade arriving to the dashboard changing. The first version took about 4 seconds, and each part of that wait had a reason: late trades need time to arrive (2 s), a Kafka transaction has to commit (up to 1 s), and the API read the database once a second.

Those reasons apply to totals. They don't apply to the last price: a missed trade makes a total wrong, but a newer price simply replaces an older one.

## Decision

Two speeds, for two kinds of number:

- **Live prices.** The API also reads `processed-trades` directly, without waiting for transactions to commit (`read_uncommitted`), and sends each symbol's last price over `/ws/prices`. After a crash such a trade may be written again, so this feed carries nothing that is added up, ignores trades older than the one showing, and is never stored.
- **Results.** A window is stored 0.2 s after it ends. If trades for it arrive up to 2 s late, it is stored again with them included, and the dashboard replaces the row. The database keeps whichever version has more trades.
- **Alerts** still wait the full 2 s, because an alert can't be taken back.

## Consequences

Measured while running normally at 10,000 trades a second:

| | Median | 95% | 99% |
|---|---|---|---|
| Price: trade enters Kafka → API sends it (5 minutes, 3 million trades) | 15 ms | 25 ms | 36 ms |
| Price: trade enters Kafka → on screen (30 seconds, production build) | 17 ms | 26 ms | 39 ms |
| Result: window ends → API sends it (5 minutes) | 1.3 s | 1.5 s | 1.5 s |
| The same before this change | 3.6 s | 4.2 s | 4.2 s |

The delay of results differs each time the jobs start: later runs measured between about 1 and 1.9 s at the 99th percentile. Prices stayed between 24 and 36 ms on a quiet machine.

The health panel and Grafana show both delays. In the development build (`make dashboard`) the page itself is slower, and the 99th percentile on screen was about 70 ms.

- **The price on screen can be ahead of the chart** by a second or two.
- **A result can change** for up to 2 s after it first appears. With 1% of trades sent up to 1.5 s late, most windows were corrected at least once, and every one ended up equal to a recount of the raw trades, even with the worker killed meanwhile. Normally the simulator sends trades in order, so corrections are rare. `SIM_LATE_TRADE_SHARE=0.01` turns late trades on.
- **Live prices stop when the normalizer does,** since they come from its output. Reading raw trades would avoid that, but would show prices that haven't been validated.

Two settings mattered more than any code:

- **Kafka answers a consumer's fetches one at a time.** Three of the eight partitions are always empty. When a fetch covered only those, it waited the default 500 ms, and trades in the busy partitions waited with it: half of all trades were over 100 ms late. Capping the wait at 10 ms brought the 99th percentile from 507 ms to 17 ms at that point in the pipeline.
- **Each producer held trades for 20 ms** to fill its batches. 5 ms is enough at this rate.
