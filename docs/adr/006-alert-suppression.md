# 006: Alert once for each anomaly

**Status:** accepted. Changed in January 2027: it used to allow one alert every 10 seconds.

## Context

An anomaly lasting several seconds is unusual in every one of them, and the detector scores each second. Without a rule it raises the same alert again each second, and people stop reading a feed that repeats itself.

## Decision

- **An anomaly alerts when it starts.** It is over once 10 seconds pass without it, for that symbol and type. Other symbols and types are unaffected.
- **One that isn't over alerts again every minute,** so that something coming and going isn't forgotten.
- **After a minute without a break it is the new normal.** The detector keeps learning the level an anomaly is at, and switches to it then. If the anomaly ends sooner, the old baseline is still there.

Time is measured in event time, so a replay suppresses the same alerts as the live run.

## Consequences

Measured with `make backtest` over 348 simulated minutes, on random seeds not used for choosing settings. A quarter of the 696 injected anomalies last 5 to 30 seconds, the rest up to 5.

| Anomaly lasts | Alerts if every second raised one | Shown | Fewer | Most possible | Shown per anomaly |
|---|---|---|---|---|---|
| up to 5 s | 1,243 | 494 | 60% | 60% | 1.00 |
| over 5 s | 3,297 | 187 | 94% | 94% | 1.00 |
| all | 4,540 | 681 | 85% | 85% | 1.00 |

- **The percentage describes the anomalies more than the rule.** "Most possible" is one alert for each anomaly caught. The original goal was 80%, and the first measurement was 60%, because every simulated anomaly then lasted 5 seconds at most and so had little to repeat. The old rule, run on today's longer mix, removes 77%. Shown per anomaly is the fairer measure.
- **The quiet time hardly matters for repeats.** 5 seconds and 30 seconds both give one alert for each anomaly. Longer hides more separate ones that follow closely: 99.4% are caught at 5 seconds, 98.2% at 10 and 95.6% at 30.
- **Long anomalies used to blind the detector.** It took 10 unusual seconds in a row for a new normal and relearned from nothing, which took 20 more seconds, and the end of the anomaly then looked like another one.
- **Suppression doesn't fix a noisy detector.** The first detector scored single trades and raised about 98 alerts a minute from ordinary noise, even with this rule. Scoring whole seconds against a baseline brought that to 0.16 a minute, and backtesting showed what was left: nearly all false volume alerts came while another symbol had a burst. The others then got few trades, and an average of few trades is noisy. Allowing for that brought false alerts to 0.05 a minute, with just as many anomalies caught.

### Why the thresholds stayed the same

| | Caught | False alerts a minute |
|---|---|---|
| Price over 2.5σ | 97.2% | 0.35 |
| **Price over 3σ** | 98.1% | 0.04 |
| Price over 4σ | 98.1% | 0.00 |
| Trade size over 1.5σ | 97.3% | 0.03 |
| **Trade size over 2.5σ** | 97.3% | 0.00 |
| Trade size over 4σ | 97.3% | 0.00 |
| Rate over 2× usual | 98.4% | 0.11 |
| **Rate over 3× usual** | 99.2% | 0.00 |
| Rate over 5× usual | 89.4% | 0.00 |

These come from different seeds than the results above. On this data a higher price threshold looks free: fewer false alerts, and nothing missed. That is only because injected anomalies are far larger than the threshold (a 2–5% jump within a second, or trades 8 to 12 times the usual size). Real ones come in all sizes, and a higher threshold would miss the small ones without this data showing it. So they stay where the specification put them.
