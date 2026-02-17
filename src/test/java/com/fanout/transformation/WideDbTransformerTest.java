package com.fanout.transformation;

import com.fanout.model.CanonicalRecord;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.BinaryDecoder;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for {@link WideDbTransformer} — validates Avro binary serialization
 * of {@link CanonicalRecord} using the {@code record.avsc} schema.
 */
class WideDbTransformerTest {

    private WideDbTransformer transformer;
    private Schema schema;

    @BeforeEach
    void setUp() {
        transformer = new WideDbTransformer();
        try (InputStream schemaStream = getClass().getClassLoader()
                .getResourceAsStream("record.avsc")) {
            schema = new Schema.Parser().parse(schemaStream);
        } catch (Exception e) {
            fail("Failed to load Avro schema: " + e.getMessage());
        }
    }

    @Test
    @DisplayName("getSinkType returns 'wideDb'")
    void testGetSinkType() {
        assertEquals("wideDb", transformer.getSinkType());
    }

    @Test
    @DisplayName("Transform produces valid Avro binary that can be deserialized")
    void testTransformProducesDeserializableAvro() throws Exception {
        CanonicalRecord record = createTestRecord("REC001");

        byte[] result = transformer.transform(record);
        assertNotNull(result);
        assertTrue(result.length > 0);

        // Deserialize to verify valid Avro
        GenericDatumReader<GenericRecord> reader = new GenericDatumReader<>(schema);
        BinaryDecoder decoder = DecoderFactory.get().binaryDecoder(
                new ByteArrayInputStream(result), null);
        GenericRecord avroRecord = reader.read(null, decoder);

        assertEquals("REC001", avroRecord.get("id").toString());
        assertEquals("2024-01-15T10:00:00Z", avroRecord.get("timestamp").toString());
    }

    @Test
    @DisplayName("Transform preserves payload map in Avro format")
    @SuppressWarnings("unchecked")
    void testTransformPreservesPayload() throws Exception {
        CanonicalRecord record = createTestRecord("REC002");

        byte[] result = transformer.transform(record);

        GenericDatumReader<GenericRecord> reader = new GenericDatumReader<>(schema);
        BinaryDecoder decoder = DecoderFactory.get().binaryDecoder(
                new ByteArrayInputStream(result), null);
        GenericRecord avroRecord = reader.read(null, decoder);

        Map<CharSequence, CharSequence> payload =
                (Map<CharSequence, CharSequence>) avroRecord.get("payload");
        assertNotNull(payload);
        assertEquals("Alice", payload.get(new org.apache.avro.util.Utf8("name")).toString());
        assertEquals("30", payload.get(new org.apache.avro.util.Utf8("age")).toString());
    }

    @Test
    @DisplayName("Transform handles empty payload")
    @SuppressWarnings("unchecked")
    void testTransformEmptyPayload() throws Exception {
        CanonicalRecord record = new CanonicalRecord("REC003", "2024-01-15T10:00:02Z",
                new LinkedHashMap<>());

        byte[] result = transformer.transform(record);

        GenericDatumReader<GenericRecord> reader = new GenericDatumReader<>(schema);
        BinaryDecoder decoder = DecoderFactory.get().binaryDecoder(
                new ByteArrayInputStream(result), null);
        GenericRecord avroRecord = reader.read(null, decoder);

        Map<CharSequence, CharSequence> payload =
                (Map<CharSequence, CharSequence>) avroRecord.get("payload");
        assertTrue(payload.isEmpty());
    }

    @Test
    @DisplayName("Multiple transforms produce identical output")
    void testIdempotentTransform() throws Exception {
        CanonicalRecord record = createTestRecord("REC004");

        byte[] result1 = transformer.transform(record);
        byte[] result2 = transformer.transform(record);

        assertArrayEquals(result1, result2);
    }

    private CanonicalRecord createTestRecord(String id) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("name", "Alice");
        payload.put("age", "30");
        return new CanonicalRecord(id, "2024-01-15T10:00:00Z", payload);
    }
}
