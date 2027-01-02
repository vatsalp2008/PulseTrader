"""The anomaly detector. Pure: no Kafka, database or clock.

Scores whole 1s windows, not single trades. At ~1K trades/sec per symbol, ordinary
noise puts some individual trade past 3 sigma every second, so per-trade scoring
alerts continuously. Each window's average price, average trade size and trade
count are compared with an EWMA baseline of that symbol's recent windows:

  - a variance floor stops tiny moves in quiet periods from scoring highly
  - anomalous windows are kept out of the baseline so they can't mask the next
    one; if they persist, the new level becomes the baseline
  - an anomaly alerts once, not every second it lasts

The velocity rule differs from the spec, whose fixed 500 trades/sec is below the
normal rate here (1-2K/sec per symbol). It compares each symbol with its own
usual rate instead.

Must behave exactly like Detector.java in flink_jobs/; test_golden.py and
DetectorGoldenTest hold them together.
"""
from __future__ import annotations

import math
import os
from dataclasses import dataclass, field, fields
from typing import NamedTuple

PRICE_SPIKE, VOLUME_SURGE, TRADE_VELOCITY = "PRICE_SPIKE", "VOLUME_SURGE", "TRADE_VELOCITY"


@dataclass(frozen=True)
class DetectorSettings:
    """Each can be set with an environment variable, such as PRICE_Z."""

    baseline_alpha: float = 0.033       # weight of each new window; about a minute of them
    warmup_windows: int = 20            # needed before a baseline is trusted
    price_z: float = 3.0
    volume_z: float = 2.5
    # Smallest standard deviation used for scoring, as a fraction of the baseline.
    price_sd_floor: float = 0.0005
    volume_sd_floor: float = 0.20
    # A busy symbol can't reach a high multiple: SPY normally gets ~17% of all
    # trades, so even a burst that takes nearly everything is only about 5x.
    velocity_mult: float = 3.0
    velocity_floor: int = 200
    rebase_windows: int = 60            # anomalous this many windows in a row: the new normal
    suppress_ms: int = 10_000           # an anomaly is over once this long passes without it...
    repeat_ms: int = 60_000             # ...and one that isn't over alerts again this often

    @classmethod
    def from_env(cls) -> DetectorSettings:
        return cls(**{
            f.name: type(f.default)(os.environ[f.name.upper()])
            for f in fields(cls) if os.getenv(f.name.upper())
        })


class StreamingStats:
    """EWMA mean and variance."""

    __slots__ = ("n", "mean", "var")

    def __init__(self) -> None:
        self.n, self.mean, self.var = 0, 0.0, 0.0

    def update(self, x: float, alpha: float) -> None:
        if self.n == 0:
            self.mean, self.var = x, 0.0
        else:
            d = x - self.mean
            self.mean += alpha * d
            self.var = (1 - alpha) * (self.var + alpha * d * d)
        self.n += 1


class Baseline:
    """Recent normal behaviour of one per-window measurement."""

    def __init__(self) -> None:
        self.stats = StreamingStats()
        self._shifted = StreamingStats()    # the level of the anomaly in progress

    @property
    def mean(self) -> float:
        return self.stats.mean

    def z(self, x: float, sd_floor: float) -> float:
        """Standard deviations from the mean, treating the deviation as at least sd_floor x mean."""
        sd = max(math.sqrt(self.stats.var), sd_floor * abs(self.stats.mean))
        return 0.0 if self.stats.n == 0 or sd <= 0 else (x - self.stats.mean) / sd

    def observe(self, x: float, anomalous: bool, settings: DetectorSettings) -> None:
        if not anomalous:
            if self._shifted.n:
                self._shifted = StreamingStats()
            self.stats.update(x, settings.baseline_alpha)
            return
        self._shifted.update(x, settings.baseline_alpha)
        if self._shifted.n >= settings.rebase_windows:
            self.stats, self._shifted = self._shifted, StreamingStats()


@dataclass
class DetectorState:
    """What is remembered about one symbol."""

    price: Baseline = field(default_factory=Baseline)
    volume: Baseline = field(default_factory=Baseline)
    velocity: Baseline = field(default_factory=Baseline)
    last_alert: dict[str, int] = field(default_factory=dict)
    last_anomaly: dict[str, int] = field(default_factory=dict)


class Alert(NamedTuple):
    start_ms: int
    symbol: str
    kind: str
    severity: str
    score: float        # sigmas; for TRADE_VELOCITY, the multiple of the usual rate
    observed: float
    baseline: float
    description: str


class Detector:
    def __init__(self, settings: DetectorSettings | None = None) -> None:
        self.settings = settings or DetectorSettings.from_env()
        self.suppressed = 0     # anomalous windows that raised no alert, as repeats

    def inspect(
        self, symbol: str, start: int, count: int, sum_qty: int, sum_price: float, state: DetectorState,
    ) -> list[Alert]:
        """Alerts to raise for one 1s window. Windows must come in time order."""
        s, alerts = self.settings, []

        def check(kind: str, severity: str, baseline: Baseline, observed: float,
                  score: float, anomalous: bool, description: str) -> None:
            anomalous = anomalous and baseline.stats.n >= s.warmup_windows
            if anomalous:
                seen, alerted = state.last_anomaly.get(kind), state.last_alert.get(kind)
                if seen is None or start - seen >= s.suppress_ms or start - alerted >= s.repeat_ms:
                    state.last_alert[kind] = start
                    alerts.append(Alert(start, symbol, kind, severity, score, observed, baseline.mean, description))
                else:
                    self.suppressed += 1
                state.last_anomaly[kind] = start
            baseline.observe(observed, anomalous, s)

        usual = state.velocity.mean      # trades a second

        # Price spike: two-sided.
        price = sum_price / count
        z = state.price.z(price, s.price_sd_floor)
        check(PRICE_SPIKE, "HIGH", state.price, price, z, abs(z) > s.price_z,
              f"1s average price {z:+.1f} sigma from its recent mean")

        # Volume surge: unusually large trades. Uses average trade size so that a
        # burst of ordinary trades is reported once, as TRADE_VELOCITY. Trade sizes
        # vary so much that an average of few trades is noisy: with a quarter of the
        # usual trades it strays twice as far.
        size = sum_qty / count
        z = state.volume.z(size, s.volume_sd_floor) / math.sqrt(max(1.0, usual / count))
        check(VOLUME_SURGE, "MEDIUM", state.volume, size, z, z > s.volume_z,
              f"1s average trade size {z:+.1f} sigma from its recent mean")

        multiple = count / usual if usual > 0 else 0.0
        check(TRADE_VELOCITY, "HIGH", state.velocity, float(count), multiple,
              count > max(s.velocity_floor, s.velocity_mult * usual),
              f"{count:,} trades/s vs about {usual:,.0f}/s normally ({multiple:.1f}x)")
        return alerts
