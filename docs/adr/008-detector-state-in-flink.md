# 008: Keep detector baselines in Flink, not Redis

**Status:** accepted. Replaces the original plan to use Redis.

## Context

The detector compares each second with what is normal for that symbol, so it needs a baseline per symbol that survives restarts. The first design kept baselines in Redis for fast lookups.

The problem is recovery. After a crash Flink rewinds and replays several seconds of trades. Redis would not rewind: its baselines would already include those trades, which would then be counted twice.

## Decision

Keep baselines and suppression timers in Flink's keyed state. Flink saves them in the same checkpoint as its position in Kafka, so the two always agree.

## Consequences

- After a crash the baselines match the trades being replayed exactly.
- No network call per lookup, and one less service that can fail.
- The state is tiny: about 45 KB per checkpoint for all eight symbols.
- Other services can't read the baselines. Nothing needs to today, and each alert carries the baseline it was compared with.
- Redis was removed from the project, since nothing else used it.
