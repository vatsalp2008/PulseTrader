package com.pulsetrader.normalizer;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

import com.pulsetrader.Trades;
import com.pulsetrader.avro.Side;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema.KafkaSinkContext;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;

class SamePartitionSerializerTest {
    private static ProducerRecord<byte[], byte[]> write(String symbol, int sourcePartition, int partitions) {
        KafkaSinkContext context = new KafkaSinkContext() {
            @Override
            public int getParallelInstanceId() {
                return 0;
            }

            @Override
            public int getNumberOfParallelInstances() {
                return 1;
            }

            @Override
            public int[] getPartitionsForTopic(String topic) {
                return new int[partitions];
            }
        };
        NormalizedTrade trade =
                new NormalizedTrade(Trades.processed(symbol, Trades.T0, 100, 1, Side.BUY), sourcePartition);
        return new SamePartitionSerializer("out", value -> new byte[] {7}).serialize(trade, context, 123L);
    }

    @Test
    void partitionFollowsTheSourceNotTheSymbol() {
        assertEquals(6, write("AAPL", 6, 8).partition());
        assertEquals(2, write("AAPL", 2, 8).partition());
        assertEquals(6, write("SPY", 6, 8).partition());
        assertArrayEquals("SPY".getBytes(), write("SPY", 6, 8).key());
    }

    @Test
    void wrapsWhenTheOutputTopicHasFewerPartitions() {
        assertEquals(1, write("AAPL", 5, 4).partition());
    }
}
