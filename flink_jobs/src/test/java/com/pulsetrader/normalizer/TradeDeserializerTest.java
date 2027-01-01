package com.pulsetrader.normalizer;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.pulsetrader.Trades;
import com.pulsetrader.avro.TradeEvent;
import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.client.MockSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.ConnectException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.EncoderFactory;
import org.apache.avro.specific.SpecificDatumWriter;
import org.apache.flink.api.common.functions.util.ListCollector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class TradeDeserializerTest {
    private final MockSchemaRegistryClient registry = new MockSchemaRegistryClient();
    private byte[] good;

    @BeforeEach
    void encodeGoodTrade() throws Exception {
        int id = registry.register("raw-trades-value", new AvroSchema(TradeEvent.getClassSchema()));
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        bytes.write(0);
        bytes.write(ByteBuffer.allocate(4).putInt(id).array());
        BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(bytes, null);
        new SpecificDatumWriter<>(TradeEvent.class).write(Trades.raw(), encoder);
        encoder.flush();
        good = bytes.toByteArray();
    }

    private static SourceRecord decode(SchemaRegistryClient client, byte[] payload) throws IOException {
        TradeDeserializer deserializer = new TradeDeserializer(() -> client);
        deserializer.open(null);
        List<SourceRecord> out = new ArrayList<>();
        deserializer.deserialize(new ConsumerRecord<>("raw-trades", 3, 42L, null, payload), new ListCollector<>(out));
        assertEquals(1, out.size());
        return out.get(0);
    }

    @Test
    void decodesAGoodTrade() throws IOException {
        SourceRecord record = decode(registry, good);
        assertEquals(Trades.raw(), record.trade);
        assertNull(record.decodeError);
        assertEquals(3, record.partition);
        assertEquals(42, record.offset);
    }

    @Test
    void badMessagesBecomeErrorsInsteadOfExceptions() throws IOException {
        byte[] unknownSchema = good.clone();
        unknownSchema[4] = 99;
        byte[][] bad = {
            null,
            {},
            "{\"symbol\":\"AAPL\"}".getBytes(),
            unknownSchema,
            Arrays.copyOf(good, good.length - 8),
            Arrays.copyOf(good, good.length + 4),
        };
        for (byte[] payload : bad) {
            SourceRecord record = decode(registry, payload);
            assertNull(record.trade, () -> Arrays.toString(payload));
            assertNotNull(record.decodeError);
            assertArrayEquals(payload == null ? new byte[0] : payload, record.payload);
        }
    }

    @Test
    void unreachableRegistryFailsTheJobInsteadOfRejectingGoodTrades() {
        SchemaRegistryClient down = new MockSchemaRegistryClient() {
            @Override
            public io.confluent.kafka.schemaregistry.ParsedSchema getSchemaById(int id) throws IOException {
                throw new ConnectException("Connection refused");
            }
        };
        assertThrows(IOException.class, () -> decode(down, good));
    }
}
