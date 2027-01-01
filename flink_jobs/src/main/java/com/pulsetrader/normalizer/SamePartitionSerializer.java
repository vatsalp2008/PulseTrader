package com.pulsetrader.normalizer;

import com.pulsetrader.avro.ProcessedTrade;
import java.nio.charset.StandardCharsets;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.kafka.clients.producer.ProducerRecord;

/**
 * Writes each trade to the partition number it was read from.
 *
 * <p>Downstream jobs track event time per partition, so each partition must stay in
 * time order. Partitioning by key would break that whenever this job is catching up:
 * raw partitions are then read at different speeds, and a partition that mixed
 * symbols from a fast one and a slow one would make the slow symbols' trades look
 * late, and they would be dropped.
 */
class SamePartitionSerializer implements KafkaRecordSerializationSchema<NormalizedTrade> {
    private final String topic;
    private final SerializationSchema<ProcessedTrade> values;

    SamePartitionSerializer(String topic, SerializationSchema<ProcessedTrade> values) {
        this.topic = topic;
        this.values = values;
    }

    @Override
    public void open(SerializationSchema.InitializationContext context, KafkaSinkContext sinkContext) throws Exception {
        values.open(context);
    }

    @Override
    public ProducerRecord<byte[], byte[]> serialize(NormalizedTrade record, KafkaSinkContext context, Long timestamp) {
        int partitions = context.getPartitionsForTopic(topic).length;
        return new ProducerRecord<>(
                topic,
                record.partition % partitions,
                timestamp == null || timestamp < 0 ? null : timestamp,
                record.trade.getSymbol().getBytes(StandardCharsets.UTF_8),
                values.serialize(record.trade));
    }
}
