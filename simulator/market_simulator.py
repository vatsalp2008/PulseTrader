"""PulseTrader market simulator.

Generates synthetic-but-plausible trade events and publishes them to the
`raw-trades` Kafka topic as Avro (registered in the Schema Registry).

Price model : geometric Brownian motion per symbol.
Volume model: log-normal per trade.
Anomalies   : injected episodes (price spike / volume surge / velocity burst).

Run (host):   python -m simulator.market_simulator
Run (docker): handled by the `simulator` compose service.
"""
from __future__ import annotations

import heapq
import math
import signal
import time
import uuid
from collections.abc import Callable
from dataclasses import asdict, dataclass
from pathlib import Path

import numpy as np
from confluent_kafka import SerializingProducer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import StringSerializer

from simulator import config
from simulator.anomaly_injector import MARKET_RESET, AnomalyInjector, Episode

_RUNNING = True


@dataclass
class TradeBatch:
    """One symbol's trades for one batch, as parallel arrays."""

    symbol: str
    prices: np.ndarray
    quantities: np.ndarray
    is_buy: np.ndarray
    is_limit: np.ndarray
    trader_ids: np.ndarray


class TradeGenerator:
    """The market model: GBM prices, log-normal sizes, injected anomalies.

    Free of Kafka and wall-clock time, so the detector evaluation can run the
    same model the live simulator uses, faster than real time.
    """

    def __init__(
        self, rng: np.random.Generator, injector: AnomalyInjector,
        on_anomaly: Callable[[Episode], None] = lambda episode: None,
    ) -> None:
        self._rng = rng
        self._injector = injector
        self._on_anomaly = on_anomaly
        params = [config.SYMBOL_PARAMS[s] for s in config.SYMBOLS]
        self._prices = {s: p["base_price"] for s, p in config.SYMBOL_PARAMS.items()}
        self._weights = np.array([p["weight"] for p in params])
        self._events_per_batch = max(config.EVENTS_PER_SECOND // config.BATCHES_PER_SECOND, 1)

        mus = np.array([p["mu"] for p in params])
        sigmas = np.array([p["sigma"] for p in params])
        dt_years = 1.0 / config.BATCHES_PER_SECOND / config.SECONDS_PER_TRADING_YEAR
        self._drift = (mus - 0.5 * sigmas**2) * dt_years
        self._diffusion = sigmas * math.sqrt(dt_years)

    def next_batch(self, now_ms: int) -> list[TradeBatch]:
        rng = self._rng
        episode = self._injector.maybe_start(now_ms)
        if episode is not None:
            self._on_anomaly(episode)

        # Advance each symbol's price one GBM step.
        steps = np.exp(self._drift + self._diffusion * rng.standard_normal(len(config.SYMBOLS)))
        for i, s in enumerate(config.SYMBOLS):
            self._prices[s] *= float(steps[i])

        # Allocate this batch's events across symbols, boosting any symbol under
        # an active velocity episode.
        weights = self._weights * np.array(
            [self._injector.velocity_multiplier(s) for s in config.SYMBOLS]
        )
        counts = rng.multinomial(self._events_per_batch, weights / weights.sum())

        batches = []
        for symbol, n in zip(config.SYMBOLS, counts.tolist()):
            if n == 0:
                continue
            prices = self._prices[symbol] * (1.0 + rng.normal(0.0, config.MICRO_NOISE_SIGMA, n))
            quantities = rng.lognormal(config.VOLUME_LOG_MEAN, config.VOLUME_LOG_SIGMA, n)
            is_buy = rng.random(n) < config.BUY_PROBABILITY
            is_limit = rng.random(n) < config.LIMIT_ORDER_PROBABILITY
            trader_ids = rng.integers(0, config.NUM_TRADERS, n)
            price_mult, volume_mult = self._injector.multipliers(symbol)
            batches.append(TradeBatch(
                symbol=symbol,
                prices=np.round(prices * price_mult, 2),
                quantities=np.clip((quantities * volume_mult).astype(np.int64), 1, config.MAX_QUANTITY),
                is_buy=is_buy,
                is_limit=is_limit,
                trader_ids=trader_ids,
            ))
        return batches


def _install_signal_handlers() -> None:
    def _stop(signum, _frame):
        global _RUNNING
        _RUNNING = False
        print(f"\n[simulator] caught signal {signum}, draining...", flush=True)

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)


class Pacer:
    """Keeps a steady beat.

    Each deadline follows from the last one, not from when the sleep ended.
    Sleeps always overshoot a little, and at 20 batches a second that adds up to
    about 2% fewer trades than asked for.
    """

    MAX_CATCH_UP_BEATS = 20

    def __init__(self, interval: float) -> None:
        self._interval = interval
        self._next = time.perf_counter() + interval

    def wait(self) -> None:
        now = time.perf_counter()
        if self._next > now:
            time.sleep(self._next - now)
        elif now - self._next > self.MAX_CATCH_UP_BEATS * self._interval:
            self._next = now    # after a long stall, carry on rather than send a flood
        self._next += self._interval


class LateTrades:
    """Holds a small share of trades back, and releases them out of order."""

    def __init__(self, rng: np.random.Generator, share: float, max_delay_ms: int) -> None:
        self._rng = rng
        self._share = share
        self._max_delay_ms = max_delay_ms
        self._held: list[tuple[int, int, dict]] = []
        self.count = 0

    def hold(self, trade: dict) -> bool:
        """True if the trade should not be sent yet."""
        if not self._share or self._rng.random() >= self._share:
            return False
        self.count += 1     # also keeps the heap from comparing trades
        due = trade["timestamp"] + int(self._rng.integers(1, self._max_delay_ms + 1))
        heapq.heappush(self._held, (due, self.count, trade))
        return True

    def due(self, now_ms: float) -> list[dict]:
        ready = []
        while self._held and self._held[0][0] <= now_ms:
            ready.append(heapq.heappop(self._held)[2])
        return ready


class DeliveryStats:
    def __init__(self) -> None:
        self.delivered = 0
        self.errors = 0
        self._last_err = None

    def callback(self, err, _msg):
        if err is not None:
            self.errors += 1
            self._last_err = err
        else:
            self.delivered += 1


class AnswerKey:
    """Reports each injected anomaly as it starts, for `make backtest HISTORY=...`."""

    def __init__(self) -> None:
        self._producer = SerializingProducer({
            "bootstrap.servers": config.KAFKA_BOOTSTRAP,
            "value.serializer": _build_serializer(config.INJECTED_ANOMALY_SCHEMA),
            "enable.idempotence": True,
        })

    def report(self, episode: Episode) -> None:
        self._producer.produce(config.INJECTED_ANOMALIES_TOPIC, value=asdict(episode), timestamp=episode.start_ms)
        self._producer.poll(0)

    def close(self) -> None:
        self._producer.flush(5)


def _build_serializer(schema: Path) -> AvroSerializer:
    sr = SchemaRegistryClient({"url": config.SCHEMA_REGISTRY_URL})
    # Default subject strategy => "raw-trades-value"; auto-registers on first use.
    return AvroSerializer(sr, schema.read_text())


def _build_producer(stats: DeliveryStats) -> SerializingProducer:
    return SerializingProducer(
        {
            "bootstrap.servers": config.KAFKA_BOOTSTRAP,
            "key.serializer": StringSerializer("utf_8"),
            "value.serializer": _build_serializer(config.TRADE_EVENT_SCHEMA),
            # Throughput-oriented producer tuning for a single broker.
            # Live prices wait for this, so it is short.
            "linger.ms": 5,
            "batch.num.messages": 10000,
            "compression.type": "lz4",
            # Keeps each symbol's trades in order and free of duplicates when sends
            # are retried, e.g. across a broker restart.
            "enable.idempotence": True,
            "queue.buffering.max.messages": 1_000_000,
            "on_delivery": stats.callback,
        }
    )


def main() -> None:
    _install_signal_handlers()
    rng = np.random.default_rng(config.SEED)

    stats = DeliveryStats()
    producer = _build_producer(stats)
    injector = AnomalyInjector(
        symbols=config.SYMBOLS,
        rng=rng,
        mean_interval_seconds=config.ANOMALY_MEAN_INTERVAL_SECONDS,
        batches_per_second=config.BATCHES_PER_SECOND,
        enabled=config.ANOMALY_ENABLED,
        long_share=config.LONG_ANOMALY_SHARE,
    )

    answers = AnswerKey()
    generator = TradeGenerator(rng, injector, answers.report)
    exchanges = {s: config.SYMBOL_PARAMS[s]["exchange"] for s in config.SYMBOLS}
    pacer = Pacer(1.0 / config.BATCHES_PER_SECOND)
    # Its own random numbers, so that turning it on doesn't change the market.
    late = LateTrades(np.random.default_rng(config.SEED), config.LATE_TRADE_SHARE, config.LATE_TRADE_MAX_MS)

    print(
        f"[simulator] target {config.EVENTS_PER_SECOND}/s across {len(config.SYMBOLS)} symbols "
        f"-> {config.KAFKA_BOOTSTRAP} topic={config.RAW_TRADES_TOPIC} "
        f"(anomalies {'on' if config.ANOMALY_ENABLED else 'off'})",
        flush=True,
    )

    started = int(time.time() * 1000)
    answers.report(Episode(MARKET_RESET, "*", started, started))

    produced_window = 0
    last_stats = time.perf_counter()

    while _RUNNING:
        now_ms = int(time.time() * 1000)

        for batch in generator.next_batch(now_ms):
            for price, qty, is_buy, is_limit, trader_id in zip(
                batch.prices.tolist(),
                batch.quantities.tolist(),
                batch.is_buy.tolist(),
                batch.is_limit.tolist(),
                batch.trader_ids.tolist(),
            ):
                event = {
                    "event_id": str(uuid.uuid4()),
                    "symbol": batch.symbol,
                    "timestamp": now_ms,
                    "price": price,
                    "quantity": qty,
                    "side": "BUY" if is_buy else "SELL",
                    "trader_id": f"T-{trader_id:05d}",
                    "exchange": exchanges[batch.symbol],
                    "order_type": "LIMIT" if is_limit else "MARKET",
                }
                if not late.hold(event):
                    _produce(producer, event, batch.symbol)

            produced_window += len(batch.prices)
            producer.poll(0)
        for event in late.due(now_ms):
            _produce(producer, event, event["symbol"])

        _maybe_log_stats(stats, injector, produced_window, last_stats)
        if time.perf_counter() - last_stats >= config.STATS_INTERVAL_SECONDS:
            produced_window = 0
            last_stats = time.perf_counter()

        pacer.wait()

    for event in late.due(math.inf):
        _produce(producer, event, event["symbol"])
    print("[simulator] flushing remaining messages...", flush=True)
    producer.flush(10)
    answers.close()
    print(
        f"[simulator] done. delivered={stats.delivered} errors={stats.errors} "
        f"anomalies_started={injector.started_count}",
        flush=True,
    )


def _produce(producer: SerializingProducer, event: dict, key: str) -> None:
    while True:
        try:
            producer.produce(topic=config.RAW_TRADES_TOPIC, key=key, value=event)
            return
        except BufferError:
            # Local queue full: let delivery callbacks drain it, then retry.
            producer.poll(0.1)


def _maybe_log_stats(
    stats: DeliveryStats,
    injector: AnomalyInjector,
    produced_window: int,
    last_stats: float,
) -> None:
    elapsed = time.perf_counter() - last_stats
    if elapsed < config.STATS_INTERVAL_SECONDS:
        return
    rate = produced_window / elapsed if elapsed > 0 else 0.0
    active = injector.active_symbols
    active_str = ", ".join(f"{s}:{k}" for s, k in active.items()) or "none"
    print(
        f"[simulator] ~{rate:,.0f}/s | delivered={stats.delivered:,} "
        f"errors={stats.errors} | active_anomalies={active_str}",
        flush=True,
    )


if __name__ == "__main__":
    main()
