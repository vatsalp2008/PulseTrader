"""Measure the detector trade by trade, on short anomalies only.

Runs the real market model and the real Aggregator faster than real time, with
no Kafka or database, and compares alerts with the known injected episodes.
backtest.py answers more questions, faster, but starts from finished windows.

    make detector-eval
"""
from __future__ import annotations

import argparse
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass, field

import numpy as np

from pipeline.aggregator import Aggregator
from pipeline.detector import DetectorSettings
from simulator import config
from simulator.anomaly_injector import AnomalyInjector, Episode
from simulator.market_simulator import TradeGenerator

START_MS = 1_700_000_000_000
WARMUP_MS = 30_000        # no injected episodes while baselines fill
MATCH_AFTER_MS = 1_000    # an alert is stamped with its window start


@dataclass
class Result:
    minutes: float = 0.0
    injected: Counter = field(default_factory=Counter)
    caught: Counter = field(default_factory=Counter)
    false_alerts: Counter = field(default_factory=Counter)
    raised: int = 0
    suppressed: int = 0
    missed: list[str] = field(default_factory=list)

    def merge(self, other: Result) -> None:
        self.minutes += other.minutes
        self.injected += other.injected
        self.caught += other.caught
        self.false_alerts += other.false_alerts
        self.raised += other.raised
        self.suppressed += other.suppressed
        self.missed += other.missed

    @property
    def recall(self) -> float:
        total = self.injected.total()
        return self.caught.total() / total if total else 0.0

    @property
    def false_per_minute(self) -> float:
        return self.false_alerts.total() / self.minutes


class RecordingInjector(AnomalyInjector):
    """Keeps every injected episode as ground truth: (start_ms, episode)."""

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.episodes: list[tuple[int, Episode]] = []

    def maybe_start(self, now_ms: int) -> Episode | None:
        if now_ms < START_MS + WARMUP_MS:
            return None
        episode = super().maybe_start(now_ms)
        if episode is not None:
            self.episodes.append((now_ms, episode))
        return episode


def run(seed: int, seconds: int, mean_interval_s: float = 20.0) -> Result:
    rng = np.random.default_rng(seed)
    injector = RecordingInjector(
        symbols=config.SYMBOLS, rng=rng, mean_interval_seconds=mean_interval_s,
        batches_per_second=config.BATCHES_PER_SECOND,
    )
    generator = TradeGenerator(rng, injector)
    agg = Aggregator()
    step_ms = 1000 // config.BATCHES_PER_SECOND
    alerts: list[tuple] = []

    for i in range(seconds * config.BATCHES_PER_SECOND):
        now_ms = START_MS + i * step_ms
        for batch in generator.next_batch(now_ms):
            for price, qty, is_buy in zip(
                batch.prices.tolist(), batch.quantities.tolist(), batch.is_buy.tolist()
            ):
                agg.add(batch.symbol, now_ms, price, qty, is_buy)
        if i % config.BATCHES_PER_SECOND == 0:
            alerts += agg.flush()[1]
    alerts += agg.flush(force=True)[1]
    result = score(injector.episodes, alerts, seconds)
    result.raised, result.suppressed = len(alerts), agg.detector.suppressed
    return result


def score(episodes: list[tuple[int, Episode]], alerts: list[tuple], seconds: int) -> Result:
    result = Result(minutes=(seconds - WARMUP_MS / 1000) / 60)
    fired = [(int(a[0].timestamp() * 1000), a[1], a[2]) for a in alerts]
    matched: set[int] = set()
    for start, ep in episodes:
        result.injected[ep.kind] += 1
        hits = [
            i for i, (ts, symbol, kind) in enumerate(fired)
            if symbol == ep.symbol and kind == ep.kind
            and start - MATCH_AFTER_MS < ts <= ep.end_ms
        ]
        matched.update(hits)
        if hits:
            result.caught[ep.kind] += 1
        else:
            result.missed.append(
                f"{ep.kind} {ep.symbol} {ep.end_ms - start}ms "
                f"price x{ep.price_mult:.3f} size x{ep.volume_mult:.1f} rate x{ep.velocity_mult:.0f}"
            )
    for i, (_, _, kind) in enumerate(fired):
        if i not in matched:
            result.false_alerts[kind] += 1
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seeds", type=int, default=6)
    parser.add_argument("--first-seed", type=int, default=1)
    parser.add_argument("--seconds", type=int, default=600, help="simulated seconds per seed")
    parser.add_argument("--workers", type=int, default=6)
    args = parser.parse_args()

    total = Result()
    with ProcessPoolExecutor(args.workers) as pool:
        seeds = range(args.first_seed, args.first_seed + args.seeds)
        for result in pool.map(run, seeds, [args.seconds] * args.seeds):
            total.merge(result)

    print(f"{total.minutes:.0f} simulated minutes at {config.EVENTS_PER_SECOND:,} trades/s, {args.seeds} seeds")
    print(f"{'':<16}{'injected':>9}{'caught':>8}{'recall':>8}{'false alerts':>14}")
    for kind in sorted(total.injected):
        n, c = total.injected[kind], total.caught[kind]
        print(f"{kind:<16}{n:>9}{c:>8}{c / n:>8.0%}{total.false_alerts[kind]:>14}")
    print(f"{'ALL':<16}{total.injected.total():>9}{total.caught.total():>8}{total.recall:>8.0%}"
          f"{total.false_alerts.total():>14}  ({total.false_per_minute:.2f}/min)")
    before = total.raised + total.suppressed
    print(f"{DetectorSettings.from_env().suppress_ms / 1000:g}s suppression: {before} alerts without it, {total.raised} with it "
          f"({total.suppressed / before:.0%} fewer)")
    for line in total.missed[:15]:
        print("missed:", line)


if __name__ == "__main__":
    main()
