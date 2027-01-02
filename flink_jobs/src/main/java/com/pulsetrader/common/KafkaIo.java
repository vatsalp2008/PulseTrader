package com.pulsetrader.common;

import com.pulsetrader.avro.ProcessedTrade;
import java.time.Duration;
import org.apache.avro.specific.SpecificRecordBase;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.formats.avro.registry.confluent.ConfluentRegistryAvroDeserializationSchema;
import org.apache.flink.formats.avro.registry.confluent.ConfluentRegistryAvroSerializationSchema;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.clients.producer.ProducerConfig;

/** Kafka sources and exactly-once sinks. */
public final class KafkaIo {
    public static final String BOOTSTRAP = Env.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092");
    public static final String REGISTRY = Env.get("SCHEMA_REGISTRY_URL", "http://localhost:8081");
    public static final String RAW_TRADES = Env.get("RAW_TRADES_TOPIC", "raw-trades");
    public static final String PROCESSED_TRADES = Env.get("PROCESSED_TRADES_TOPIC", "processed-trades");
    public static final String ANOMALY_ALERTS = Env.get("ANOMALY_ALERTS_TOPIC", "anomaly-alerts");
    public static final String DEAD_LETTERS = Env.get("DEAD_LETTER_TOPIC", "dead-letter-queue");

    /** How late a trade may arrive, in event time, and still be counted. */
    public static final Duration LATENESS = Duration.ofMillis(Env.getInt("LATENESS_MS", 2_000));
    /**
     * Partitions silent for this long stop holding back event time. Needed because
     * 8 symbols don't fill 8 partitions: some never receive a trade. Long enough
     * that a brief upstream stall doesn't mark busy partitions idle.
     */
    static final Duration IDLE_AFTER = Duration.ofMillis(Env.getInt("IDLE_PARTITION_MS", 15_000));
    /**
     * Must outlast a restart: if Kafka aborts a transaction that a checkpoint has
     * already counted as written, its records are lost. Below the broker's 15 min cap.
     */
    private static final String TRANSACTION_TIMEOUT_MS = "600000";
    /**
     * Kafka answers a consumer's fetches one at a time. A fetch that covers only quiet
     * partitions waits this long, and trades in the busy ones wait with it. The default
     * of 500 ms made half of all trades more than 100 ms late.
     */
    public static final String FETCH_WAIT_MS = "10";

    private KafkaIo() {}

    /**
     * Resumes from the group's committed offsets, or the start of the topic the first time.
     * Ignored when the job starts from saved state, which has its own offsets.
     */
    public static OffsetsInitializer resume() {
        if (Env.get("START_FROM", "committed").equals("latest")) {      // deploy.sh fresh
            return OffsetsInitializer.latest();
        }
        return OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST);
    }

    /**
     * Normalized trades with event-time watermarks.
     *
     * @param wait how long a window stays open for late trades before its first result
     */
    public static DataStream<ProcessedTrade> processedTrades(
            StreamExecutionEnvironment env, String groupId, Duration wait) {
        KafkaSource<ProcessedTrade> source = KafkaSource.<ProcessedTrade>builder()
                .setBootstrapServers(BOOTSTRAP)
                .setTopics(PROCESSED_TRADES)
                .setGroupId(groupId)
                .setStartingOffsets(resume())
                .setProperty(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, FETCH_WAIT_MS)
                // Only see trades from committed transactions.
                .setProperty("isolation.level", "read_committed")
                .setValueOnlyDeserializer(
                        ConfluentRegistryAvroDeserializationSchema.forSpecific(ProcessedTrade.class, REGISTRY))
                .build();
        return env.fromSource(source, tradeTime(wait), PROCESSED_TRADES).uid("source-processed-trades");
    }

    public static WatermarkStrategy<ProcessedTrade> tradeTime(Duration wait) {
        return WatermarkStrategy.<ProcessedTrade>forBoundedOutOfOrderness(wait)
                .withTimestampAssigner((trade, kafkaTime) -> trade.getTimestamp())
                .withIdleness(IDLE_AFTER);
    }

    /** Avro values, with the schema registered under the topic's name. */
    public static <T extends SpecificRecordBase> SerializationSchema<T> avro(String topic, Class<T> type) {
        return ConfluentRegistryAvroSerializationSchema.forSpecific(type, topic + "-value", REGISTRY);
    }

    /** Writes in Kafka transactions that commit with each Flink checkpoint. */
    public static <T> KafkaSink<T> exactlyOnceSink(
            KafkaRecordSerializationSchema<T> serializer, String transactionPrefix) {
        return KafkaSink.<T>builder()
                .setBootstrapServers(BOOTSTRAP)
                .setRecordSerializer(serializer)
                .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
                // deploy.sh makes this unique per deployment.
                .setTransactionalIdPrefix(transactionPrefix + "-" + Env.get("TRANSACTION_PREFIX", "local"))
                .setProperty(ProducerConfig.TRANSACTION_TIMEOUT_CONFIG, TRANSACTION_TIMEOUT_MS)
                .setProperty(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4")
                // Live prices wait for this, so it is short.
                .setProperty(ProducerConfig.LINGER_MS_CONFIG, "5")
                .build();
    }
}
