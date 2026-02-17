package com.fanout.transformation;

import com.fanout.model.CanonicalRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for {@link MqTransformer} — validates XML serialization
 * of {@link CanonicalRecord} for the MQ sink.
 */
class MqTransformerTest {

    private MqTransformer transformer;

    @BeforeEach
    void setUp() {
        transformer = new MqTransformer();
    }

    @Test
    @DisplayName("getSinkType returns 'mq'")
    void testGetSinkType() {
        assertEquals("mq", transformer.getSinkType());
    }

    @Test
    @DisplayName("Transform produces valid XML with Record root element")
    void testTransformProducesValidXml() throws Exception {
        CanonicalRecord record = createTestRecord("REC001");

        byte[] result = transformer.transform(record);
        String xml = new String(result, StandardCharsets.UTF_8);

        assertTrue(xml.startsWith("<Record>"), "XML must start with <Record>");
        assertTrue(xml.endsWith("</Record>"), "XML must end with </Record>");
        assertTrue(xml.contains("<id>REC001</id>"));
        assertTrue(xml.contains("<timestamp>2024-01-15T10:00:00Z</timestamp>"));
    }

    @Test
    @DisplayName("Transform includes payload entries with key attributes")
    void testTransformIncludesPayloadEntries() throws Exception {
        CanonicalRecord record = createTestRecord("REC002");

        byte[] result = transformer.transform(record);
        String xml = new String(result, StandardCharsets.UTF_8);

        assertTrue(xml.contains("<entry key=\"name\">Alice</entry>"));
        assertTrue(xml.contains("<entry key=\"age\">30</entry>"));
    }

    @Test
    @DisplayName("Transform escapes XML special characters")
    void testTransformEscapesXmlCharacters() throws Exception {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("formula", "a < b & c > d");
        CanonicalRecord record = new CanonicalRecord("REC003", "2024-01-15T10:00:02Z", payload);

        byte[] result = transformer.transform(record);
        String xml = new String(result, StandardCharsets.UTF_8);

        assertTrue(xml.contains("a &lt; b &amp; c &gt; d"),
                "Special characters must be escaped: " + xml);
    }

    @Test
    @DisplayName("Transform handles empty payload")
    void testTransformEmptyPayload() throws Exception {
        CanonicalRecord record = new CanonicalRecord("REC004", "2024-01-15T10:00:03Z",
                new LinkedHashMap<>());

        byte[] result = transformer.transform(record);
        String xml = new String(result, StandardCharsets.UTF_8);

        assertTrue(xml.contains("<payload></payload>") || xml.contains("<payload/>"),
                "Empty payload should produce empty payload element");
    }

    @Test
    @DisplayName("Transform handles null payload gracefully")
    void testTransformNullPayload() throws Exception {
        CanonicalRecord record = new CanonicalRecord("REC005", "2024-01-15T10:00:04Z", null);

        byte[] result = transformer.transform(record);
        String xml = new String(result, StandardCharsets.UTF_8);

        // Should not throw, and should still have Record/id/timestamp elements
        assertTrue(xml.contains("<id>REC005</id>"));
    }

    private CanonicalRecord createTestRecord(String id) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("name", "Alice");
        payload.put("age", "30");
        return new CanonicalRecord(id, "2024-01-15T10:00:00Z", payload);
    }
}
