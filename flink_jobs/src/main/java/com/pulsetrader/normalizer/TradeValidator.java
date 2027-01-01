package com.pulsetrader.normalizer;

import com.pulsetrader.avro.RejectReason;
import com.pulsetrader.avro.TradeEvent;
import java.time.Duration;

/** Decides whether a decoded trade is plausible. */
final class TradeValidator {
    static final double MAX_PRICE = 1_000_000;
    static final int MAX_QUANTITY = 10_000_000;
    /**
     * A trade from the future would push event time forward and make every correct
     * trade after it look late, so only small clock differences are allowed.
     */
    static final long MAX_CLOCK_SKEW_MS = Duration.ofSeconds(5).toMillis();

    record Rejection(RejectReason reason, String detail) {}

    private TradeValidator() {}

    /** Returns null for a valid trade. */
    static Rejection check(TradeEvent trade, long nowMs) {
        if (isBlank(trade.getEventId())) {
            return new Rejection(RejectReason.MISSING_FIELD, "event_id is blank");
        }
        if (isBlank(trade.getSymbol())) {
            return new Rejection(RejectReason.MISSING_FIELD, "symbol is blank");
        }
        double price = trade.getPrice();
        // Written so that NaN is rejected too.
        if (!(price > 0 && price <= MAX_PRICE)) {
            return new Rejection(RejectReason.INVALID_PRICE, "price is " + price);
        }
        int quantity = trade.getQuantity();
        if (quantity <= 0 || quantity > MAX_QUANTITY) {
            return new Rejection(RejectReason.INVALID_QUANTITY, "quantity is " + quantity);
        }
        long timestamp = trade.getTimestamp();
        if (timestamp <= 0) {
            return new Rejection(RejectReason.INVALID_TIMESTAMP, "timestamp is " + timestamp);
        }
        if (timestamp > nowMs + MAX_CLOCK_SKEW_MS) {
            return new Rejection(RejectReason.INVALID_TIMESTAMP,
                    "timestamp is " + (timestamp - nowMs) + " ms in the future");
        }
        return null;
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }
}
