package com.pulsetrader.normalizer;

import com.pulsetrader.avro.TradeEvent;
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import java.io.EOFException;
import java.io.IOException;
import java.io.Serializable;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Map;
import org.apache.avro.Schema;
import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.specific.SpecificDatumReader;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;

/**
 * Decodes Confluent-framed Avro trades without letting a bad message stop the job.
 *
 * <p>Flink's own registry deserializer throws on a malformed message, and the job
 * would then restart and hit the same message forever. Here a bad message becomes
 * a {@link SourceRecord} with an error, which ends up in the dead-letter queue.
 *
 * <p>An unreachable Schema Registry is different: the message may be fine, so that
 * does fail the job, and Flink retries from the last checkpoint.
 */
public class TradeDeserializer implements KafkaRecordDeserializationSchema<SourceRecord> {
    private static final int HEADER_BYTES = 5; // magic byte 0, then a 4-byte schema id
    private static final int NOT_FOUND = 404;

    public interface ClientFactory extends Serializable {
        SchemaRegistryClient create();
    }

    private final ClientFactory clientFactory;
    private transient SchemaRegistryClient client;
    private transient Map<Integer, SpecificDatumReader<TradeEvent>> readers;
    private transient BinaryDecoder decoder;

    public TradeDeserializer(String registryUrl) {
        this(() -> new CachedSchemaRegistryClient(registryUrl, 100));
    }

    TradeDeserializer(ClientFactory clientFactory) {
        this.clientFactory = clientFactory;
    }

    @Override
    public void open(DeserializationSchema.InitializationContext context) {
        client = clientFactory.create();
        readers = new HashMap<>();
    }

    @Override
    public void deserialize(ConsumerRecord<byte[], byte[]> message, Collector<SourceRecord> out) throws IOException {
        SourceRecord record = new SourceRecord();
        record.topic = message.topic();
        record.partition = message.partition();
        record.offset = message.offset();
        record.payload = message.value() == null ? new byte[0] : message.value();
        decode(record);
        out.collect(record);
    }

    private void decode(SourceRecord record) throws IOException {
        byte[] payload = record.payload;
        if (payload.length < HEADER_BYTES || payload[0] != 0) {
            record.decodeError = "not Confluent-framed Avro (" + payload.length + " bytes)";
            return;
        }
        int schemaId = ByteBuffer.wrap(payload, 1, 4).getInt();
        SpecificDatumReader<TradeEvent> reader = reader(schemaId);
        if (reader == null) {
            record.decodeError = "schema id " + schemaId + " is not registered";
            return;
        }
        try {
            decoder = DecoderFactory.get().binaryDecoder(payload, HEADER_BYTES, payload.length - HEADER_BYTES, decoder);
            record.trade = reader.read(null, decoder);
            if (!decoder.isEnd()) {
                record.trade = null;
                record.decodeError = "unexpected bytes after the trade";
            }
        } catch (IOException | RuntimeException e) {
            // Avro reports corrupt input with many exception types.
            record.trade = null;
            record.decodeError = e instanceof EOFException
                    ? "message is cut short"
                    : e.getClass().getSimpleName() + ": " + e.getMessage();
        }
    }

    /** Null if the registry says the schema doesn't exist. Throws if it can't be asked. */
    private SpecificDatumReader<TradeEvent> reader(int schemaId) throws IOException {
        SpecificDatumReader<TradeEvent> reader = readers.get(schemaId);
        if (reader == null) {
            Schema written;
            try {
                written = (Schema) client.getSchemaById(schemaId).rawSchema();
            } catch (RestClientException e) {
                if (e.getStatus() == NOT_FOUND) {
                    return null;
                }
                throw new IOException("Schema Registry error for schema id " + schemaId, e);
            }
            reader = new SpecificDatumReader<>(written, TradeEvent.getClassSchema());
            readers.put(schemaId, reader);
        }
        return reader;
    }

    @Override
    public TypeInformation<SourceRecord> getProducedType() {
        return TypeInformation.of(SourceRecord.class);
    }
}
