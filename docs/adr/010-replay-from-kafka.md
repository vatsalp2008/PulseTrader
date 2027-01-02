# 010: Replay past trades from Kafka

**Status:** accepted.

## Context

Kafka keeps the last 15 to 25 minutes of trades, not only the results worked out from them. After an alert, it is useful to go back and watch what led to it. The database alone could redraw the charts, but it has no single trades, so it can't show prices moving as they did.

## Decision

The dashboard can go back to a past minute and play it again at 1×, 2× or 5×. The trades are read from `processed-trades` again and go through the same windowing and detector code as the Python aggregator ([`pipeline/aggregator.py`](../../pipeline/aggregator.py)).

- **A separate process for each replay.** At 5× it handles 50,000 trades a second. In the API's own process, that would hold up the live prices. It also runs at a lower priority, reads at most ten times as fast as real time, and gets only about 30 seconds ahead of the viewer.
- **The API decides when each message is sent,** so changing the speed takes effect at once and nothing is read again.
- **Replays start on a whole minute,** so that every window in them, including the 1-minute ones, is complete.
- **The detector is prepared from the database.** It compares each second with the minutes before it, so it first gets the ten minutes of stored windows before the start. Without them it would stay silent for the first 20 seconds.
- **The panels don't know it is a replay.** They already took their data through one interface, `MarketSource`, which the recorded demo uses too. History up to the start comes from the usual endpoints, with a new `at` parameter.
- **Nothing is stored,** and the live pipeline isn't involved.

## Consequences

- **A replay gives the results that were stored at the time.** In two checks at 5×, covering 439 seconds of trading, all 4,208 windows matched the stored ones to the last decimal or one off it, and the same 7 alerts were raised. One alert's score differed by 0.03, because the live detector had been restarted shortly before and had less history than the replay.
- **Live prices are hardly affected.** In alternating 9-second stretches with and without a 5× replay, 99.7% of 720,000 live prices were sent within 25 ms either way, and all within 50 ms. That needs spare processor time: with the laptop overloaded by other programs, 83% made 50 ms without a replay and 70% with one.
- **Only recent trades can be replayed.** How far back depends on the trading rate, because Kafka's limit here is 256 MB for each partition. If the trades are deleted during a replay, it stops and says so.
- **A trade more than 2 s late is left out,** as it is by the Flink detector.
- At most three replays run at once. Each uses up to half a processor core.

Two of Kafka's client defaults got in the way:

- `consume(500, timeout)` waits for all 500 messages, not for the first. On an empty partition it always waited the full 10 seconds.
- With a small read-ahead limit, the client pauses for a second whenever it is full (`fetch.queue.backoff.ms`). That held the replay to 3.6× with the processor nearly idle. At 20 ms, the same code can read at 23×.
