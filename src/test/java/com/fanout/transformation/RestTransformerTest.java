package com.fanout.transformation;

import com.fanout.model.CanonicalRecord;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for {@link RestTransformer} — validates JSON serialization
 * of {@link CanonicalRecord} for the REST sink.
 */
class RestTransformerTest {

    private RestTransformer transformer;
    private ObjectMapper objectMapper;

    @BeforeEach
    void setUp() {
        transformer = new RestTransformer();
        objectMapper = new ObjectMapper();
    }

    @Test
    @DisplayName("getSinkType returns 'rest'")
    void testGetSinkType() {
        assertEquals("rest", transformer.getSinkType());
    }

    @Test
    @DisplayName("Transform produces valid JSON with all fields")
    void testTransformProducesValidJson() throws Exception {
        CanonicalRecord record = createTestRecord("REC001", "2024-01-15T10:00:00Z");

        byte[] result = transformer.transform(record);
        assertNotNull(result);
        assertTrue(result.length > 0);

        // Parse back to verify valid JSON
        JsonNode json = objectMapper.readTree(result);
        assertEquals("REC001", json.get("id").asText());
        assertEquals("2024-01-15T10:00:00Z", json.get("timestamp").asText());
        assertNotNull(json.get("payload"));
        assertEquals("Alice", json.get("payload").get("name").asText());
        assertEquals("30", json.get("payload").get("age").asText());
    }

    @Test
    @DisplayName("Transform handles empty payload")
    void testTransformEmptyPayload() throws Exception {
        CanonicalRecord record = new CanonicalRecord("REC002", "2024-01-15T10:00:01Z",
                new LinkedHashMap<>());

        byte[] result = transformer.transform(record);
        JsonNode json = objectMapper.readTree(result);

        assertEquals("REC002", json.get("id").asText());
        assertTrue(json.get("payload").isEmpty());
    }

    @Test
    @DisplayName("Transform handles special characters in payload values")
    void testTransformSpecialCharacters() throws Exception {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("message", "Hello \"World\" & <Friends>");
        CanonicalRecord record = new CanonicalRecord("REC003", "2024-01-15T10:00:02Z", payload);

        byte[] result = transformer.transform(record);
        JsonNode json = objectMapper.readTree(result);

        assertEquals("Hello \"World\" & <Friends>", json.get("payload").get("message").asText());
    }

    @Test
    @DisplayName("Multiple transforms produce independent outputs")
    void testIdempotentTransform() throws Exception {
        CanonicalRecord record = createTestRecord("REC004", "2024-01-15T10:00:03Z");

        byte[] result1 = transformer.transform(record);
        byte[] result2 = transformer.transform(record);

        assertArrayEquals(result1, result2);
    }

    private CanonicalRecord createTestRecord(String id, String timestamp) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("name", "Alice");
        payload.put("age", "30");
        payload.put("city", "NYC");
        return new CanonicalRecord(id, timestamp, payload);
    }
}
