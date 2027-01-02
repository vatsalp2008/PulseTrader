package com.pulsetrader.normalizer;

import com.pulsetrader.avro.DeadLetter;
import com.pulsetrader.avro.ProcessedTrade;
import com.pulsetrader.common.Env;
import com.pulsetrader.common.Jobs;
import com.pulsetrader.common.KafkaIo;
import java.time.Duration;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.kafka.clients.consumer.ConsumerConfig;

/**
 * Job 1: raw-trades -> processed-trades, with rejects to dead-letter-queue.
 *
 * <p>Both outputs are Kafka transactions committed by checkpoints, so each raw trade
 * appears downstream exactly once even across failures. Readers only see a trade
 * once its checkpoint commits, which makes the checkpoint interval part of the
 * pipeline's latency. This job keeps almost no state, so it can afford a short one.
 */
public final class TradeNormalizerJob {
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env =
                Jobs.environment(Duration.ofMillis(Env.getInt("NORMALIZER_CHECKPOINT_MS", 1_000)));

        KafkaSource<SourceRecord> source = KafkaSource.<SourceRecord>builder()
                .setBootstrapServers(KafkaIo.BOOTSTRAP)
                .setTopics(KafkaIo.RAW_TRADES)
                .setGroupId("pulsetrader-normalizer")
                .setStartingOffsets(KafkaIo.resume())
                .setDeserializer(new TradeDeserializer(KafkaIo.REGISTRY))
                .setProperty(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, KafkaIo.FETCH_WAIT_MS)
                .build();

        SingleOutputStreamOperator<NormalizedTrade> trades = env
                .fromSource(source, WatermarkStrategy.noWatermarks(), KafkaIo.RAW_TRADES)
                .uid("source-raw-trades")
                .process(new NormalizeFunction())
                .name("validate and enrich")
                .uid("normalize");

        trades.sinkTo(KafkaIo.exactlyOnceSink(
                        new SamePartitionSerializer(
                                KafkaIo.PROCESSED_TRADES,
                                KafkaIo.avro(KafkaIo.PROCESSED_TRADES, ProcessedTrade.class)),
                        "normalizer-trades"))
                .name(KafkaIo.PROCESSED_TRADES)
                .uid("sink-processed-trades");

        trades.getSideOutput(NormalizeFunction.REJECTED)
                .sinkTo(KafkaIo.exactlyOnceSink(
                        KafkaRecordSerializationSchema.<DeadLetter>builder()
                                .setTopic(KafkaIo.DEAD_LETTERS)
                                .setValueSerializationSchema(KafkaIo.avro(KafkaIo.DEAD_LETTERS, DeadLetter.class))
                                .build(),
                        "normalizer-rejects"))
                .name(KafkaIo.DEAD_LETTERS)
                .uid("sink-dead-letters");

        env.execute("trade-normalizer");
    }
}
