"""Controlled anomaly injection for the market simulator.

Three episode types match the detector's three rules:

  PRICE_SPIKE    - multiply a symbol's price for a short burst (a sharp jump)
  VOLUME_SURGE   - multiply a symbol's trade quantity for a short burst
  TRADE_VELOCITY - multiply a symbol's trade *frequency* for a few seconds

Injected magnitudes are approximate, not calibrated to an exact sigma: the
detector decides what crosses its thresholds. Episodes are time-bounded and at
most one is active per symbol at a time. Most last up to 5 seconds, and a share
of them (`long_share`) 5 to 30.

The injector is pure with respect to its RNG (inject a seeded numpy Generator
for deterministic tests).
"""
from __future__ import annotations

from dataclasses import dataclass

import numpy as np

PRICE_SPIKE = "PRICE_SPIKE"
VOLUME_SURGE = "VOLUME_SURGE"
TRADE_VELOCITY = "TRADE_VELOCITY"
EPISODE_TYPES = (PRICE_SPIKE, VOLUME_SURGE, TRADE_VELOCITY)
# Reported when the simulator starts: every price jumps back to its base. Not an
# injected anomaly, but it looks like one in every symbol.
MARKET_RESET = "MARKET_RESET"
LONG_SECONDS = (5.0, 30.0)


@dataclass
class Episode:
    kind: str
    symbol: str
    start_ms: int
    end_ms: int
    price_mult: float = 1.0
    volume_mult: float = 1.0
    velocity_mult: float = 1.0


class AnomalyInjector:
    def __init__(
        self,
        symbols: list[str],
        rng: np.random.Generator,
        mean_interval_seconds: float = 45.0,
        batches_per_second: int = 20,
        enabled: bool = True,
        long_share: float = 0.0,
    ) -> None:
        self._symbols = symbols
        self._rng = rng
        self._enabled = enabled
        self._long_share = long_share
        # Per-batch probability of starting an episode such that the expected
        # gap between episodes is ~mean_interval_seconds.
        batches_per_interval = max(mean_interval_seconds * batches_per_second, 1.0)
        self._start_prob = 1.0 / batches_per_interval
        self._active: dict[str, Episode] = {}
        self.started_count = 0

    # -- lifecycle ----------------------------------------------------------
    def maybe_start(self, now_ms: int) -> Episode | None:
        """Called once per batch. May start a new episode on a free symbol."""
        self._expire(now_ms)
        if not self._enabled or self._rng.random() >= self._start_prob:
            return None

        free = [s for s in self._symbols if s not in self._active]
        if not free:
            return None

        symbol = str(self._rng.choice(free))
        kind = str(self._rng.choice(EPISODE_TYPES))
        episode = self._build(kind, symbol, now_ms)
        if self._rng.random() < self._long_share:
            episode.end_ms = now_ms + int(self._rng.uniform(*LONG_SECONDS) * 1000)
        self._active[symbol] = episode
        self.started_count += 1
        return episode

    def _build(self, kind: str, symbol: str, now_ms: int) -> Episode:
        r = self._rng
        if kind == PRICE_SPIKE:
            direction = 1.0 if r.random() < 0.5 else -1.0
            magnitude = r.uniform(0.02, 0.05)  # 2-5% jump
            return Episode(
                kind=kind, symbol=symbol, start_ms=now_ms,
                end_ms=now_ms + int(r.uniform(300, 1000)),
                price_mult=1.0 + direction * magnitude,
            )
        if kind == VOLUME_SURGE:
            return Episode(
                kind=kind, symbol=symbol, start_ms=now_ms,
                end_ms=now_ms + int(r.uniform(500, 1500)),
                volume_mult=float(r.uniform(8.0, 12.0)),
            )
        # TRADE_VELOCITY
        return Episode(
            kind=kind, symbol=symbol, start_ms=now_ms,
            end_ms=now_ms + int(r.uniform(2000, 5000)),
            velocity_mult=float(r.uniform(30.0, 50.0)),
        )

    def _expire(self, now_ms: int) -> None:
        expired = [s for s, ep in self._active.items() if ep.end_ms <= now_ms]
        for s in expired:
            del self._active[s]

    # -- effects ------------------------------------------------------------
    def apply(self, symbol: str, price: float, quantity: int) -> tuple[float, int]:
        """Transform a single event's price/quantity if an episode is active."""
        ep = self._active.get(symbol)
        if ep is None:
            return price, quantity
        return price * ep.price_mult, int(quantity * ep.volume_mult)

    def multipliers(self, symbol: str) -> tuple[float, float]:
        """(price_mult, volume_mult) for the symbol's active episode, else (1, 1).

        Fetched once per symbol per batch since it's constant across the batch.
        """
        ep = self._active.get(symbol)
        if ep is None:
            return 1.0, 1.0
        return ep.price_mult, ep.volume_mult

    def velocity_multiplier(self, symbol: str) -> float:
        ep = self._active.get(symbol)
        return ep.velocity_mult if ep is not None else 1.0

    @property
    def active_symbols(self) -> dict[str, str]:
        """symbol -> episode kind, for the currently active episodes."""
        return {s: ep.kind for s, ep in self._active.items()}
