package com.fanout.transformation;

import com.fanout.model.CanonicalRecord;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Transforms a {@link CanonicalRecord} into JSON format for the REST sink.
 *
 * <p>Output format:</p>
 * <pre>
 * {"id":"REC001","timestamp":"...","payload":{"name":"Alice","age":"30"}}
 * </pre>
 */
public class RestTransformer implements TransformationStrategy {

    private static final Logger logger = LoggerFactory.getLogger(RestTransformer.class);
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    /** {@inheritDoc} */
    @Override
    public String getSinkType() {
        return "rest";
    }

    /**
     * Serializes the record to a JSON byte array using Jackson.
     *
     * @param record the canonical record to serialize
     * @return JSON-encoded bytes
     * @throws Exception if serialization fails
     */
    @Override
    public byte[] transform(CanonicalRecord record) throws Exception {
        Map<String, Object> json = new LinkedHashMap<>();
        json.put("id", record.getId());
        json.put("timestamp", record.getTimestamp());
        json.put("payload", record.getPayload());

        byte[] result = OBJECT_MAPPER.writeValueAsBytes(json);
        logger.trace("REST transform for record {}: {} bytes", record.getId(), result.length);
        return result;
    }
}
