package com.pulsetrader.detector;

import com.pulsetrader.avro.AnomalyAlert;
import com.pulsetrader.avro.ProcessedTrade;
import com.pulsetrader.common.Database;
import com.pulsetrader.common.Env;
import com.pulsetrader.common.Jobs;
import com.pulsetrader.common.KafkaIo;
import com.pulsetrader.common.SymbolWindow;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/** Job 3: processed-trades -> anomaly-alerts topic and the anomaly_events table. */
public final class AnomalyDetectorJob {
    private static final String INSERT = """
            INSERT INTO anomaly_events
                (time, symbol, alert_type, severity, z_score, observed, baseline, description)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (symbol, alert_type, time) DO NOTHING
            """;

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env =
                Jobs.environment(Duration.ofMillis(Env.getInt("CHECKPOINT_MS", 5_000)));

        DataStream<AnomalyAlert> alerts =
                // An alert can't be taken back, so this waits for late trades before scoring.
                detect(KafkaIo.processedTrades(env, "pulsetrader-detector", KafkaIo.LATENESS), DetectorSettings.fromEnv());

        alerts.sinkTo(KafkaIo.exactlyOnceSink(
                        KafkaRecordSerializationSchema.<AnomalyAlert>builder()
                                .setTopic(KafkaIo.ANOMALY_ALERTS)
                                .setKeySerializationSchema(alert -> alert.getSymbol().getBytes(StandardCharsets.UTF_8))
                                .setValueSerializationSchema(KafkaIo.avro(KafkaIo.ANOMALY_ALERTS, AnomalyAlert.class))
                                .build(),
                        "detector-alerts"))
                .name(KafkaIo.ANOMALY_ALERTS)
                .uid("sink-alerts");

        alerts.sinkTo(Database.<AnomalyAlert>upsertSink(INSERT, (statement, alert) -> {
                    statement.setObject(1, Database.time(alert.getTimestamp()));
                    statement.setString(2, alert.getSymbol());
                    statement.setString(3, alert.getAlertType().name());
                    statement.setString(4, alert.getSeverity().name());
                    statement.setDouble(5, alert.getZScore());
                    statement.setDouble(6, alert.getObservedValue());
                    statement.setDouble(7, alert.getBaselineValue());
                    statement.setString(8, alert.getDescription());
                }))
                .name("anomaly_events")
                .uid("sink-anomaly-events");

        env.execute("anomaly-detector");
    }

    static DataStream<AnomalyAlert> detect(DataStream<ProcessedTrade> trades, DetectorSettings settings) {
        return SymbolWindow.tumbling(trades, Duration.ofSeconds(1))
                .name("1s windows")
                .uid("window-1s")
                .keyBy(window -> window.symbol)
                .process(new DetectFunction(settings))
                .name("detect anomalies")
                .uid("detect");
    }
}
