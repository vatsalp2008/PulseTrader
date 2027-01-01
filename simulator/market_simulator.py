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

import math
import signal
import time
import uuid

import numpy as np
from confluent_kafka import SerializingProducer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import StringSerializer

from simulator import config
from simulator.anomaly_injector import AnomalyInjector

_RUNNING = True


def _install_signal_handlers() -> None:
    def _stop(signum, _frame):
        global _RUNNING
        _RUNNING = False
        print(f"\n[simulator] caught signal {signum}, draining...", flush=True)

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)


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


def _build_serializer() -> AvroSerializer:
    sr = SchemaRegistryClient({"url": config.SCHEMA_REGISTRY_URL})
    schema_str = config.TRADE_EVENT_SCHEMA.read_text()
    # Default subject strategy => "raw-trades-value"; auto-registers on first use.
    return AvroSerializer(sr, schema_str)


def _build_producer(stats: DeliveryStats) -> SerializingProducer:
    return SerializingProducer(
        {
            "bootstrap.servers": config.KAFKA_BOOTSTRAP,
            "key.serializer": StringSerializer("utf_8"),
            "value.serializer": _build_serializer(),
            # Throughput-oriented producer tuning for a single broker.
            "linger.ms": 20,
            "batch.num.messages": 10000,
            "compression.type": "lz4",
            "acks": "1",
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
    )

    prices = {s: p["base_price"] for s, p in config.SYMBOL_PARAMS.items()}
    base_weights = np.array([config.SYMBOL_PARAMS[s]["weight"] for s in config.SYMBOLS])
    mus = np.array([config.SYMBOL_PARAMS[s]["mu"] for s in config.SYMBOLS])
    sigmas = np.array([config.SYMBOL_PARAMS[s]["sigma"] for s in config.SYMBOLS])
    exchanges = {s: config.SYMBOL_PARAMS[s]["exchange"] for s in config.SYMBOLS}

    batch_interval = 1.0 / config.BATCHES_PER_SECOND
    events_per_batch = max(config.EVENTS_PER_SECOND // config.BATCHES_PER_SECOND, 1)
    dt_years = batch_interval / config.SECONDS_PER_TRADING_YEAR

    print(
        f"[simulator] target {config.EVENTS_PER_SECOND}/s across {len(config.SYMBOLS)} symbols "
        f"-> {config.KAFKA_BOOTSTRAP} topic={config.RAW_TRADES_TOPIC} "
        f"(anomalies {'on' if config.ANOMALY_ENABLED else 'off'})",
        flush=True,
    )

    produced_window = 0
    last_stats = time.perf_counter()

    while _RUNNING:
        batch_start = time.perf_counter()
        now_ms = int(time.time() * 1000)

        injector.maybe_start(now_ms)

        # Advance each symbol's price one GBM step.
        z = rng.standard_normal(len(config.SYMBOLS))
        drift = (mus - 0.5 * sigmas**2) * dt_years
        diffusion = sigmas * math.sqrt(dt_years) * z
        for i, s in enumerate(config.SYMBOLS):
            prices[s] *= math.exp(drift[i] + diffusion[i])

        # Allocate this batch's events across symbols, boosting any symbol under
        # an active velocity episode.
        weights = base_weights * np.array(
            [injector.velocity_multiplier(s) for s in config.SYMBOLS]
        )
        counts = rng.multinomial(events_per_batch, weights / weights.sum())

        for i, symbol in enumerate(config.SYMBOLS):
            n = int(counts[i])
            if n == 0:
                continue

            base_price = prices[symbol]
            ev_prices = base_price * (1.0 + rng.normal(0.0, config.MICRO_NOISE_SIGMA, n))
            ev_qty = rng.lognormal(config.VOLUME_LOG_MEAN, config.VOLUME_LOG_SIGMA, n)
            is_buy = rng.random(n) < config.BUY_PROBABILITY
            is_limit = rng.random(n) < config.LIMIT_ORDER_PROBABILITY
            trader_ids = rng.integers(0, config.NUM_TRADERS, n)
            pmult, vmult = injector.multipliers(symbol)

            for j in range(n):
                price = round(ev_prices[j] * pmult, 2)
                qty = min(max(int(ev_qty[j] * vmult), 1), config.MAX_QUANTITY)
                event = {
                    "event_id": str(uuid.uuid4()),
                    "symbol": symbol,
                    "timestamp": now_ms,
                    "price": price,
                    "quantity": qty,
                    "side": "BUY" if is_buy[j] else "SELL",
                    "trader_id": f"T-{int(trader_ids[j]):05d}",
                    "exchange": exchanges[symbol],
                    "order_type": "LIMIT" if is_limit[j] else "MARKET",
                }
                _produce(producer, event, symbol)

            produced_window += n
            producer.poll(0)

        _maybe_log_stats(stats, injector, produced_window, last_stats)
        if time.perf_counter() - last_stats >= config.STATS_INTERVAL_SECONDS:
            produced_window = 0
            last_stats = time.perf_counter()

        # Hold the batch cadence.
        sleep_for = batch_interval - (time.perf_counter() - batch_start)
        if sleep_for > 0:
            time.sleep(sleep_for)

    print("[simulator] flushing remaining messages...", flush=True)
    producer.flush(10)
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
