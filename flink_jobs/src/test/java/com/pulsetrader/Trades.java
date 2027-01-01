package com.pulsetrader;

import com.pulsetrader.avro.OrderType;
import com.pulsetrader.avro.ProcessedTrade;
import com.pulsetrader.avro.Side;
import com.pulsetrader.avro.TradeEvent;
import com.pulsetrader.common.SymbolWindow;
import com.pulsetrader.common.TradeStats;

/** Test data. */
public final class Trades {
    /** A whole minute, so every window size starts here. */
    public static final long T0 = 1_700_000_040_000L;

    private Trades() {}

    public static TradeEvent raw() {
        return new TradeEvent("id-1", "AAPL", T0, 100.5, 10, Side.BUY, "T-00001", "NASDAQ", OrderType.MARKET);
    }

    public static ProcessedTrade processed(String symbol, long time, double price, int quantity, Side side) {
        ProcessedTrade trade = new ProcessedTrade();
        trade.setEventId(symbol + time);
        trade.setSymbol(symbol);
        trade.setTimestamp(time);
        trade.setPrice(price);
        trade.setQuantity(quantity);
        trade.setSide(side);
        trade.setNotionalValue(price * quantity);
        return trade;
    }

    public static SymbolWindow window(String symbol, long start, long count, long quantity, double priceSum) {
        TradeStats stats = new TradeStats();
        stats.count = count;
        stats.quantity = quantity;
        stats.priceSum = priceSum;
        return new SymbolWindow(symbol, start, stats);
    }

    /** 300 trades of 10 shares at the given price. */
    public static SymbolWindow quietWindow(int second, double price) {
        return window("AAPL", T0 + second * 1000L, 300, 3_000, price * 300);
    }
}
