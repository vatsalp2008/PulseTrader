package com.pulsetrader.common;

import com.pulsetrader.avro.ProcessedTrade;
import com.pulsetrader.avro.Side;
import org.apache.flink.api.common.functions.AggregateFunction;

/** Running totals for one symbol and window. A Flink POJO, so it can live in state. */
public class TradeStats {
    public long count;
    public long quantity;
    public double priceSum;
    /** Sum of price x quantity. */
    public double notional;
    public long buys;

    TradeStats copy() {
        TradeStats copy = new TradeStats();
        copy.count = count;
        copy.quantity = quantity;
        copy.priceSum = priceSum;
        copy.notional = notional;
        copy.buys = buys;
        return copy;
    }

    public double averagePrice() {
        return priceSum / count;
    }

    public double vwap() {
        return quantity > 0 ? notional / quantity : averagePrice();
    }

    public double averageSize() {
        return (double) quantity / count;
    }

    public double buyRatio() {
        return (double) buys / count;
    }

    /** Folds trades in one at a time, so a window stores totals and never the trades. */
    public static class Collector implements AggregateFunction<ProcessedTrade, TradeStats, TradeStats> {
        @Override
        public TradeStats createAccumulator() {
            return new TradeStats();
        }

        @Override
        public TradeStats add(ProcessedTrade trade, TradeStats stats) {
            stats.count++;
            stats.quantity += trade.getQuantity();
            stats.priceSum += trade.getPrice();
            stats.notional += trade.getNotionalValue();
            if (trade.getSide() == Side.BUY) {
                stats.buys++;
            }
            return stats;
        }

        @Override
        public TradeStats getResult(TradeStats stats) {
            return stats;
        }

        @Override
        public TradeStats merge(TradeStats a, TradeStats b) {
            a.count += b.count;
            a.quantity += b.quantity;
            a.priceSum += b.priceSum;
            a.notional += b.notional;
            a.buys += b.buys;
            return a;
        }
    }
}
