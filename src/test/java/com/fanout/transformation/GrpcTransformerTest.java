package com.fanout.transformation;

import com.fanout.model.CanonicalRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for {@link GrpcTransformer} — validates the gRPC binary frame
 * format: [0x00 header][4-byte length][UTF-8 JSON payload].
 */
class GrpcTransformerTest {

    private GrpcTransformer transformer;

    @BeforeEach
    void setUp() {
        transformer = new GrpcTransformer();
    }

    @Test
    @DisplayName("getSinkType returns 'grpc'")
    void testGetSinkType() {
        assertEquals("grpc", transformer.getSinkType());
    }

    @Test
    @DisplayName("Transform produces valid gRPC frame structure")
    void testTransformProducesValidFrame() throws Exception {
        CanonicalRecord record = createTestRecord("REC001");

        byte[] result = transformer.transform(record);
        assertNotNull(result);
        assertTrue(result.length > 5, "Frame must be at least 5 bytes (1 header + 4 length)");

        // Verify header byte is 0x00
        assertEquals(0x00, result[0], "First byte must be gRPC header marker 0x00");

        // Verify length field matches actual payload
        ByteBuffer lengthBuffer = ByteBuffer.wrap(result, 1, 4);
        int declaredLength = lengthBuffer.getInt();
        int actualPayloadLength = result.length - 5;
        assertEquals(declaredLength, actualPayloadLength,
                "Declared length must match actual payload length");
    }

    @Test
    @DisplayName("Payload portion of gRPC frame is valid UTF-8 JSON")
    void testPayloadIsValidJson() throws Exception {
        CanonicalRecord record = createTestRecord("REC002");

        byte[] result = transformer.transform(record);
        String jsonPayload = new String(result, 5, result.length - 5, StandardCharsets.UTF_8);

        assertTrue(jsonPayload.contains("\"id\""));
        assertTrue(jsonPayload.contains("\"REC002\""));
        assertTrue(jsonPayload.contains("\"timestamp\""));
        assertTrue(jsonPayload.contains("\"payload\""));
    }

    @Test
    @DisplayName("Transform handles empty payload map")
    void testTransformEmptyPayload() throws Exception {
        CanonicalRecord record = new CanonicalRecord("REC003", "2024-01-15T10:00:02Z",
                new LinkedHashMap<>());

        byte[] result = transformer.transform(record);

        // Should still produce a valid frame
        assertEquals(0x00, result[0]);
        ByteBuffer lengthBuffer = ByteBuffer.wrap(result, 1, 4);
        int declaredLength = lengthBuffer.getInt();
        assertEquals(result.length - 5, declaredLength);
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
