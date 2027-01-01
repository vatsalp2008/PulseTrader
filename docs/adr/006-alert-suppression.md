# 006: Suppress repeat alerts for 10 seconds

**Status:** accepted

## Context

An anomaly lasting several seconds is unusual in every one of them, and the detector scores each second. Without a rule it raises the same alert again each second, and people stop reading a feed that repeats itself.

## Decision

After an alert, hold back further alerts of the same type for the same symbol for 10 seconds. Other symbols and other alert types are unaffected.

Time is measured in event time, so a replay suppresses the same alerts as the live run.

## Consequences

Measured with `make detector-eval` over 114 minutes of simulated trading with 343 known anomalies:

| Gap | Alerts | Fewer | Anomalies caught |
|---|---|---|---|
| none | 905 | | 343 |
| 5 s | 361 | 60% | 341 |
| **10 s** | 355 | 61% | 340 |
| 30 s | 341 | 62% | 327 |

- Most of the benefit arrives by 5 seconds. At 30 seconds, separate anomalies start to be hidden. Ten seconds is safe, but 5 would do as well on this data.
- The original estimate was 80% fewer alerts. The measured figure is lower because most injected anomalies last only a few seconds, so each has few repeats to hold back.
- A second, separate anomaly of the same type within 10 seconds is hidden.
- An anomaly that lasts longer than 10 seconds alerts again, which is intended: it is still going on.
- **Suppression doesn't fix a noisy detector.** The first detector scored single trades and raised about 98 alerts a minute from ordinary noise, even with this rule. Scoring whole seconds against a baseline brought false alerts to about 0.1 a minute.
- The gap is one setting for all symbols (`SUPPRESS_MS`), not tunable per symbol.
