# 007: Send rejected messages to a dead-letter queue

**Status:** accepted

## Context

Some messages can't be used: they don't decode, a field is missing, or a value makes no sense. Stopping on one blocks every trade behind it. This happened with our Python aggregator, which restarted 11 times on the same bad message. Skipping them silently hides real problems.

## Decision

The normalizer sends every rejected message to the `dead-letter-queue` topic and carries on. Each entry holds:

- the reason, as a fixed set of codes that can be counted, and a readable detail
- the topic, partition and offset it came from
- the original bytes, unchanged

Rejects are committed at the same checkpoints as good trades, so a crash neither loses nor repeats them.

A trade dated more than 5 seconds in the future is also rejected. One such timestamp would move the event clock ahead and make every trade after it look late.

An unreachable schema registry is **not** a reason to reject. The message may be fine, so the job stops and retries.

## Consequences

- Nothing is dropped without a trace. In failure tests, every malformed message sent reached the queue with the right reason.
- The dashboard shows counts by reason and the latest examples. `make bad-messages` sends one of each kind to try it.
- Entries are kept for an hour, like every topic here. A real system would keep them much longer.
- There is no tool to replay them. The original bytes make one possible, but nobody has needed it.
- Only the normalizer checks trades. Later stages trust what it passes on.
