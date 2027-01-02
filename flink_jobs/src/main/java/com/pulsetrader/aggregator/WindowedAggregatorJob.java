package com.pulsetrader.aggregator;

import com.pulsetrader.avro.ProcessedTrade;
import com.pulsetrader.common.Database;
import com.pulsetrader.common.Env;
import com.pulsetrader.common.Jobs;
import com.pulsetrader.common.KafkaIo;
import com.pulsetrader.common.SymbolWindow;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.flink.connector.jdbc.JdbcStatementBuilder;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Job 2: processed-trades -> 1s, 5s and 1m metrics per symbol in TimescaleDB.
 *
 * <p>A window is stored soon after it ends, and stored again if trades for it arrive
 * later, up to the same limit as the detector's. Nearly every window is right first time.
 */
public final class WindowedAggregatorJob {
    /** Stored window_size -> length. */
    static final Map<String, Duration> WINDOWS = new LinkedHashMap<>();

    static {
        WINDOWS.put("1s", Duration.ofSeconds(1));
        WINDOWS.put("5s", Duration.ofSeconds(5));
        WINDOWS.put("1m", Duration.ofMinutes(1));
    }

    /** How long after a window ends its first result is stored. */
    static final Duration FIRST_RESULT = Duration.ofMillis(Env.getInt("FIRST_RESULT_MS", 200));

    /** If a window is written twice, the version built from more trades wins. */
    private static final String UPSERT = """
            INSERT INTO trade_metrics
                (time, symbol, window_size, vwap, trade_count, volume, buy_ratio, avg_price)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (symbol, window_size, time) DO UPDATE SET
                vwap        = EXCLUDED.vwap,
                trade_count = EXCLUDED.trade_count,
                volume      = EXCLUDED.volume,
                buy_ratio   = EXCLUDED.buy_ratio,
                avg_price   = EXCLUDED.avg_price
            WHERE EXCLUDED.trade_count > trade_metrics.trade_count
            """;

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env =
                Jobs.environment(Duration.ofMillis(Env.getInt("CHECKPOINT_MS", 5_000)));
        DataStream<ProcessedTrade> trades = KafkaIo.processedTrades(env, "pulsetrader-aggregator", FIRST_RESULT);

        WINDOWS.forEach((name, size) -> SymbolWindow.tumbling(trades, size, KafkaIo.LATENESS.minus(FIRST_RESULT))
                .name(name + " windows")
                .uid("window-" + name)
                .sinkTo(Database.upsertSink(UPSERT, bind(name)))
                .name("trade_metrics " + name)
                .uid("sink-metrics-" + name));

        env.execute("windowed-aggregator");
    }

    private static JdbcStatementBuilder<SymbolWindow> bind(String windowSize) {
        return (statement, window) -> {
            statement.setObject(1, Database.time(window.start));
            statement.setString(2, window.symbol);
            statement.setString(3, windowSize);
            statement.setDouble(4, window.stats.vwap());
            statement.setLong(5, window.stats.count);
            statement.setLong(6, window.stats.quantity);
            statement.setDouble(7, window.stats.buyRatio());
            statement.setDouble(8, window.stats.averagePrice());
        };
    }
}
