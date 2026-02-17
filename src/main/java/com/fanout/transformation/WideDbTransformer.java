package com.fanout.transformation;

import com.fanout.model.CanonicalRecord;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.EncoderFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.util.HashMap;
import java.util.Map;

/**
 * Transforms a {@link CanonicalRecord} into Apache Avro binary format for
 * the Wide-Column DB sink.
 *
 * <p>Uses the Avro schema defined in {@code src/main/resources/record.avsc}
 * to serialize records into a compact binary representation suitable for
 * high-throughput database upserts.</p>
 */
public class WideDbTransformer implements TransformationStrategy {

    private static final Logger logger = LoggerFactory.getLogger(WideDbTransformer.class);
    private final Schema schema;

    /**
     * Constructs the transformer, loading the Avro schema from the classpath.
     *
     * @throws RuntimeException if the schema file cannot be loaded or parsed
     */
    public WideDbTransformer() {
        try (InputStream schemaStream = getClass().getClassLoader()
                .getResourceAsStream("record.avsc")) {
            if (schemaStream == null) {
                throw new IllegalStateException("Avro schema file 'record.avsc' not found on classpath");
            }
            this.schema = new Schema.Parser().parse(schemaStream);
            logger.debug("Loaded Avro schema: {}", schema.getFullName());
        } catch (Exception exception) {
            throw new RuntimeException("Failed to load Avro schema", exception);
        }
    }

    /** {@inheritDoc} */
    @Override
    public String getSinkType() {
        return "wideDb";
    }

    /**
     * Serializes the record to Avro binary format using the pre-loaded schema.
     *
     * @param record the canonical record to serialize
     * @return Avro-encoded binary bytes
     * @throws Exception if serialization fails
     */
    @Override
    public byte[] transform(CanonicalRecord record) throws Exception {
        GenericRecord avroRecord = new GenericData.Record(schema);
        avroRecord.put("id", record.getId());
        avroRecord.put("timestamp", record.getTimestamp());

        // Convert payload to Map<String, String> as required by Avro schema
        Map<String, String> payloadMap = new HashMap<>();
        if (record.getPayload() != null) {
            for (Map.Entry<String, Object> entry : record.getPayload().entrySet()) {
                payloadMap.put(entry.getKey(), String.valueOf(entry.getValue()));
            }
        }
        avroRecord.put("payload", payloadMap);

        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        GenericDatumWriter<GenericRecord> datumWriter = new GenericDatumWriter<>(schema);
        BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(outputStream, null);
        datumWriter.write(avroRecord, encoder);
        encoder.flush();

        byte[] result = outputStream.toByteArray();
        logger.trace("WideDB transform for record {}: {} bytes", record.getId(), result.length);
        return result;
    }
}
