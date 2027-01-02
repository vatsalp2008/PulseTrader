package com.pulsetrader.common;

import com.pulsetrader.avro.ProcessedTrade;
import java.time.Duration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

/** The finished totals of one symbol's window. */
public class SymbolWindow {
    public String symbol;
    public long start;
    public TradeStats stats;

    public SymbolWindow() {}

    public SymbolWindow(String symbol, long start, TradeStats stats) {
        this.symbol = symbol;
        this.start = start;
        this.stats = stats;
    }

    /** Event-time tumbling windows per symbol. Later trades are dropped and counted by Flink. */
    public static SingleOutputStreamOperator<SymbolWindow> tumbling(DataStream<ProcessedTrade> trades, Duration size) {
        return tumbling(trades, size, Duration.ZERO);
    }

    /** As above, but each trade up to {@code corrections} later than that emits its window again. */
    public static SingleOutputStreamOperator<SymbolWindow> tumbling(
            DataStream<ProcessedTrade> trades, Duration size, Duration corrections) {
        return trades.keyBy(ProcessedTrade::getSymbol)
                .window(TumblingEventTimeWindows.of(size))
                .allowedLateness(corrections)
                .aggregate(new TradeStats.Collector(), new AttachWindow());
    }

    private static class AttachWindow extends ProcessWindowFunction<TradeStats, SymbolWindow, String, TimeWindow> {
        @Override
        public void process(String symbol, Context context, Iterable<TradeStats> stats, Collector<SymbolWindow> out) {
            // A copy, because a late trade would change these totals while they wait to be stored.
            out.collect(new SymbolWindow(symbol, context.window().getStart(), stats.iterator().next().copy()));
        }
    }
}
