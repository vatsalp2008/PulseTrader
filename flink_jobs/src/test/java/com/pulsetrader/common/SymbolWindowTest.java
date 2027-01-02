package com.pulsetrader.common;

import static com.pulsetrader.Trades.T0;
import static com.pulsetrader.Trades.processed;
import static org.junit.jupiter.api.Assertions.assertEquals;

import com.pulsetrader.avro.ProcessedTrade;
import com.pulsetrader.avro.Side;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.Test;

/** Runs the windowing on a real in-process Flink cluster. */
class SymbolWindowTest {
    /** Same 2s lateness as the jobs, but advancing on every trade so results don't depend on timing. */
    private static final WatermarkStrategy<ProcessedTrade> EVERY_TRADE = WatermarkStrategy
            .<ProcessedTrade>forGenerator(context -> new WatermarkGenerator<>() {
                @Override
                public void onEvent(ProcessedTrade trade, long time, WatermarkOutput output) {
                    output.emitWatermark(new Watermark(time - KafkaIo.LATENESS.toMillis() - 1));
                }

                @Override
                public void onPeriodicEmit(WatermarkOutput output) {}
            })
            .withTimestampAssigner((trade, time) -> trade.getTimestamp());

    private static List<SymbolWindow> run(Duration size, ProcessedTrade... input) throws Exception {
        return run(size, Duration.ZERO, input);
    }

    private static List<SymbolWindow> run(Duration size, Duration corrections, ProcessedTrade... input)
            throws Exception {
        StreamExecutionEnvironment env = Jobs.environment(Duration.ofSeconds(5));
        env.setParallelism(1);
        DataStream<ProcessedTrade> trades = env.fromData(input).assignTimestampsAndWatermarks(EVERY_TRADE);
        List<SymbolWindow> windows = new ArrayList<>();
        try (CloseableIterator<SymbolWindow> results =
                SymbolWindow.tumbling(trades, size, corrections).executeAndCollect()) {
            results.forEachRemaining(windows::add);
        }
        windows.sort(Comparator.comparing((SymbolWindow w) -> w.symbol).thenComparing(w -> w.start));
        return windows;
    }

    @Test
    void totalsAreCorrectPerSymbolAndWindow() throws Exception {
        List<SymbolWindow> windows = run(Duration.ofSeconds(1),
                processed("AAPL", T0, 100, 1, Side.BUY),
                processed("SPY", T0 + 10, 500, 2, Side.SELL),
                processed("AAPL", T0 + 999, 200, 3, Side.SELL),
                processed("AAPL", T0 + 1000, 300, 1, Side.BUY));
        assertEquals(List.of("AAPL", "AAPL", "SPY"), windows.stream().map(w -> w.symbol).toList());
        SymbolWindow first = windows.get(0);
        assertEquals(T0, first.start);
        assertEquals(2, first.stats.count);
        assertEquals(4, first.stats.quantity);
        assertEquals(175, first.stats.vwap());
        assertEquals(150, first.stats.averagePrice());
        assertEquals(0.5, first.stats.buyRatio());
        assertEquals(T0 + 1000, windows.get(1).start);
    }

    @Test
    void tradeWithinTwoSecondsIsCountedAndLaterOnesAreDropped() throws Exception {
        List<SymbolWindow> windows = run(Duration.ofSeconds(1),
                processed("AAPL", T0 + 100, 100, 1, Side.BUY),
                processed("AAPL", T0 + 2_900, 100, 1, Side.BUY),
                processed("AAPL", T0 + 200, 100, 1, Side.BUY),     // late, window still open
                processed("AAPL", T0 + 3_100, 100, 1, Side.BUY),   // closes the first window
                processed("AAPL", T0 + 300, 100, 1, Side.BUY));    // too late
        assertEquals(List.of(2L, 1L, 1L), windows.stream().map(w -> w.stats.count).toList());
    }

    @Test
    void lateTradeCorrectsAWindowAlreadySent() throws Exception {
        List<SymbolWindow> windows = run(Duration.ofSeconds(1), Duration.ofSeconds(1),
                processed("AAPL", T0 + 100, 100, 1, Side.BUY),
                processed("AAPL", T0 + 3_100, 100, 1, Side.BUY),   // first result of the first window
                processed("AAPL", T0 + 200, 400, 1, Side.BUY),     // corrects it
                processed("AAPL", T0 + 4_100, 100, 1, Side.BUY),
                processed("AAPL", T0 + 300, 100, 1, Side.BUY));    // too late even for that
        List<SymbolWindow> first = windows.stream().filter(w -> w.start == T0).toList();
        assertEquals(List.of(1L, 2L), first.stream().map(w -> w.stats.count).toList());
        assertEquals(List.of(100.0, 250.0), first.stream().map(w -> w.stats.averagePrice()).toList());
    }

    @Test
    void minuteWindowsAlignToWholeMinutes() throws Exception {
        List<SymbolWindow> windows = run(Duration.ofMinutes(1),
                processed("AAPL", T0 + 59_999, 100, 1, Side.BUY),
                processed("AAPL", T0 + 60_000, 100, 1, Side.BUY));
        assertEquals(List.of(T0, T0 + 60_000), windows.stream().map(w -> w.start).toList());
    }
}
