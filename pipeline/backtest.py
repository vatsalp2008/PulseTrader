"""Run the anomaly detector over past data, and score it against the anomalies the
simulator is known to have injected.

    make backtest                  simulated data, a few hours of it, in seconds
    make backtest HISTORY=6h       what the running pipeline stored in the past 6 hours

Both use the detector's own input: each symbol's 1s windows.

Simulated data also compares thresholds. They are compared on one set of random
seeds and the headline results come from another, so nothing is tuned on the data
it is judged by.
"""
from __future__ import annotations

import argparse
import re
from collections import Counter, defaultdict
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass, field, replace
from itertools import chain

import numpy as np

from pipeline.detector import PRICE_SPIKE, TRADE_VELOCITY, VOLUME_SURGE, Alert, Detector, DetectorSettings, DetectorState
from simulator import config
from simulator.anomaly_injector import AnomalyInjector, Episode
from simulator.market_simulator import TradeGenerator

START_MS = 1_700_000_000_000
WARMUP_MS = 30_000        # no injected anomalies while baselines fill
WINDOW_MS = 1_000         # an alert is stamped with its window's start
SHORT_MS = 5_000          # the simulator's ordinary anomalies last up to this long

TUNING_SEEDS = range(1, 13)
REPORT_SEEDS = range(1001, 1025)    # pick new ones after studying these results to change the detector
SECONDS = 900
MEAN_INTERVAL_S = 30.0    # between anomalies; enough of them to measure, few enough to recover

# symbol, start, trade count, total quantity, sum of prices
Window = tuple[str, int, int, int, float]


@dataclass
class History:
    """A stretch of market data, oldest first, and the anomalies known to be in it."""
    windows: list[Window]
    episodes: list[Episode]
    minutes: float
    ignored: list[tuple[int, int]] = field(default_factory=list)    # don't score what starts in these

    def counts(self, ms: int) -> bool:
        return not any(start <= ms < end for start, end in self.ignored)


class RecordingInjector(AnomalyInjector):
    """Keeps every injected episode."""

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.episodes: list[Episode] = []

    def maybe_start(self, now_ms: int) -> Episode | None:
        if now_ms < START_MS + WARMUP_MS:
            return None
        episode = super().maybe_start(now_ms)
        if episode is not None:
            self.episodes.append(episode)
        return episode


def simulate(seed: int, seconds: int = SECONDS, mean_interval_s: float = MEAN_INTERVAL_S) -> History:
    """The live simulator's market model, faster than real time."""
    rng = np.random.default_rng(seed)
    injector = RecordingInjector(
        symbols=config.SYMBOLS, rng=rng, mean_interval_seconds=mean_interval_s,
        batches_per_second=config.BATCHES_PER_SECOND, long_share=config.LONG_ANOMALY_SHARE,
    )
    generator = TradeGenerator(rng, injector)
    step_ms = 1000 // config.BATCHES_PER_SECOND
    windows: list[Window] = []
    for second in range(seconds):
        start = START_MS + second * 1000
        totals: dict[str, list] = defaultdict(lambda: [0, 0, 0.0])
        for i in range(config.BATCHES_PER_SECOND):
            for batch in generator.next_batch(start + i * step_ms):
                t = totals[batch.symbol]
                t[0] += len(batch.prices)
                t[1] += int(batch.quantities.sum())
                t[2] += float(batch.prices.sum())
        windows += [(symbol, start, *t) for symbol, t in totals.items()]
    return History(windows, injector.episodes, (seconds - WARMUP_MS / 1000) / 60)


def detect(history: History, settings: DetectorSettings) -> list[Alert]:
    detector, states = Detector(settings), defaultdict(DetectorState)
    return [
        alert for symbol, start, count, quantity, price_sum in history.windows
        for alert in detector.inspect(symbol, start, count, quantity, price_sum, states[symbol])
    ]


@dataclass
class Group:
    """Anomalies of one kind or length."""
    injected: int = 0
    caught: int = 0
    repeated: int = 0       # alerts if every anomalous second raised one
    shown: int = 0

    def __iadd__(self, other: Group) -> Group:
        self.injected += other.injected
        self.caught += other.caught
        self.repeated += other.repeated
        self.shown += other.shown
        return self


@dataclass
class Score:
    minutes: float = 0.0
    kinds: dict[str, Group] = field(default_factory=lambda: defaultdict(Group))
    lengths: dict[str, Group] = field(default_factory=lambda: defaultdict(Group))
    false_alerts: Counter = field(default_factory=Counter)
    false_repeated: int = 0
    missed: list[str] = field(default_factory=list)

    def __iadd__(self, other: Score) -> Score:
        self.minutes += other.minutes
        for mine, theirs in ((self.kinds, other.kinds), (self.lengths, other.lengths)):
            for name, group in theirs.items():
                mine[name] += group
        self.false_alerts += other.false_alerts
        self.false_repeated += other.false_repeated
        self.missed += other.missed
        return self

    @property
    def total(self) -> Group:
        total = Group()
        for group in self.kinds.values():
            total += group
        return total

    @property
    def recall(self) -> float:
        total = self.total
        return total.caught / total.injected if total.injected else 0.0

    @property
    def false_per_minute(self) -> float:
        return self.false_alerts.total() / self.minutes


def length_of(episode: Episode) -> str:
    return "up to 5 s" if episode.end_ms - episode.start_ms <= SHORT_MS else "over 5 s"


def match(alerts: list[Alert], episodes: list[Episode]) -> tuple[dict[int, int], list[Alert]]:
    """(alerts per episode, by its index; alerts that belong to none)"""
    by_target = defaultdict(list)
    for i, e in enumerate(episodes):
        by_target[e.symbol, e.kind].append((e.start_ms - WINDOW_MS, e.end_ms, i))
    hits, false = Counter(), []
    for alert in alerts:
        found = next((i for after, end, i in by_target[alert.symbol, alert.kind]
                      if after < alert.start_ms <= end), None)
        if found is None:
            false.append(alert)
        else:
            hits[found] += 1
    return hits, false


def score(history: History, settings: DetectorSettings, shown: list[Alert] | None = None) -> Score:
    """`shown` are the alerts raised, if they came from somewhere else."""
    episodes = [e for e in history.episodes if history.counts(e.start_ms)]

    def matched(alerts: list[Alert]) -> tuple[dict[int, int], list[Alert]]:
        return match([a for a in alerts if history.counts(a.start_ms)], episodes)

    repeated, false_repeated = matched(detect(history, replace(settings, suppress_ms=0)))
    hits, false = matched(detect(history, settings) if shown is None else shown)
    result = Score(minutes=history.minutes, false_alerts=Counter(a.kind for a in false),
                   false_repeated=len(false_repeated))
    for i, e in enumerate(episodes):
        group = Group(1, int(hits[i] > 0), repeated[i], hits[i])
        result.kinds[e.kind] += group
        result.lengths[length_of(e)] += group
        if not hits[i]:
            result.missed.append(
                f"{e.kind} {e.symbol} {(e.end_ms - e.start_ms) / 1000:.1f}s "
                f"price x{e.price_mult:.3f} size x{e.volume_mult:.1f} rate x{e.velocity_mult:.0f}")
    return result


def total_score(histories: list[History], settings: DetectorSettings, pool) -> Score:
    total = Score()
    for s in pool.map(score, histories, [settings] * len(histories)):
        total += s
    return total


def percent(part: float, whole: float) -> str:
    return f"{part / whole:.0%}" if whole else "-"


def print_score(s: Score) -> None:
    print(f"\n{'':<16}{'injected':>10}{'caught':>8}{'':>6}{'false alerts':>14}")
    for kind in sorted(s.kinds.keys() | s.false_alerts.keys()):
        g = s.kinds[kind]
        print(f"{kind:<16}{g.injected:>10}{g.caught:>8}{percent(g.caught, g.injected):>6}{s.false_alerts[kind]:>14}")
    t = s.total
    print(f"{'all':<16}{t.injected:>10}{t.caught:>8}{percent(t.caught, t.injected):>6}"
          f"{s.false_alerts.total():>14}  ({s.false_per_minute:.2f} a minute)")

    print(f"\n{'anomaly lasts':<16}{'injected':>10}{'every second':>14}{'shown':>7}{'fewer':>7}{'at best':>9}{'per anomaly':>13}")
    rows = [*sorted(s.lengths.items(), reverse=True), ("all", t)]
    for name, g in rows:
        print(f"{name:<16}{g.injected:>10}{g.repeated:>14}{g.shown:>7}{percent(g.repeated - g.shown, g.repeated):>7}"
              f"{percent(g.repeated - g.caught, g.repeated):>9}{g.shown / max(1, g.caught):>13.2f}")
    everything, shown = t.repeated + s.false_repeated, t.shown + s.false_alerts.total()
    print(f"Counting false alerts too: {everything:,} without suppression, {shown:,} with it "
          f"({percent(everything - shown, everything)} fewer)")
    print("'At best' is one alert for each anomaly caught.")


def print_thresholds(histories: list[History], current: DetectorSettings, pool) -> None:
    """Each rule's trade-off, changing one threshold at a time."""
    sweeps = [
        ("price_z", PRICE_SPIKE, (2.0, 2.5, 3.0, 3.5, 4.0, 5.0)),
        ("volume_z", VOLUME_SURGE, (1.5, 2.0, 2.5, 3.0, 4.0, 6.0)),
        ("velocity_mult", TRADE_VELOCITY, (1.5, 2.0, 2.5, 3.0, 4.0, 5.0)),
    ]
    print(f"\n{'setting':<22}{'caught':>8}{'false a minute':>16}")
    for name, kind, values in sweeps:
        for value in values:
            s = total_score(histories, replace(current, **{name: value}), pool)
            g, mark = s.kinds[kind], "  <- current" if value == getattr(current, name) else ""
            print(f"{name + ' ' + format(value, 'g'):<22}{g.caught / g.injected:>8.1%}"
                  f"{s.false_alerts[kind] / s.minutes:>16.2f}{mark}")
    print(f"\n{'quiet time':<22}{'caught':>8}{'fewer alerts':>16}{'per anomaly':>13}")
    for seconds in (1, 5, 10, 20, 30):
        t = total_score(histories, replace(current, suppress_ms=seconds * 1000), pool).total
        mark = "  <- current" if seconds * 1000 == current.suppress_ms else ""
        print(f"{seconds:>3} s{'':<17}{t.caught / t.injected:>8.1%}{percent(t.repeated - t.shown, t.repeated):>16}"
              f"{t.shown / t.caught:>13.2f}{mark}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--history", metavar="6h", help="use what the running pipeline stored")
    parser.add_argument("--workers", type=int, default=6)
    args = parser.parse_args()
    settings = DetectorSettings.from_env()

    if args.history:
        found = re.fullmatch(r"(\d+)([mh])", args.history)
        if not found:
            parser.error("--history must look like 30m or 6h")
        from pipeline.history import load     # needs Kafka and the database

        history, alerts = load(int(found[1]) / (60 if found[2] == "m" else 1))
        print(f"{history.minutes:.0f} minutes from the running pipeline")
        print("\n== The live detector's alerts ==")
        print_score(score(history, settings, shown=alerts))
        rerun, live = (
            {(a.symbol, a.kind, a.start_ms) for a in found if history.counts(a.start_ms)}
            for found in (detect(history, settings), alerts))
        print(f"\nRunning the detector again on the stored windows: {len(rerun & live)} of its {len(live)} alerts "
              f"raised again, {len(rerun - live)} extra")
        return

    with ProcessPoolExecutor(args.workers) as pool:
        histories = list(pool.map(simulate, chain(TUNING_SEEDS, REPORT_SEEDS)))
        tuning, unseen = histories[:len(TUNING_SEEDS)], histories[len(TUNING_SEEDS):]
        result = total_score(unseen, settings, pool)
        print(f"== Current settings, on {result.minutes:.0f} unseen minutes at {config.EVENTS_PER_SECOND:,} trades/s ==")
        print_score(result)
        for line in result.missed[:10]:
            print("missed:", line)
        print(f"\n== Other thresholds, on {sum(h.minutes for h in tuning):.0f} different minutes ==")
        print_thresholds(tuning, settings, pool)


if __name__ == "__main__":
    main()
