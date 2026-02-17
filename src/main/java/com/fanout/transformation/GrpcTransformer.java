package com.fanout.transformation;

import com.fanout.model.CanonicalRecord;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Transforms a {@link CanonicalRecord} into a simulated gRPC binary frame format.
 *
 * <p>Since we avoid generated Protobuf code, this uses a custom binary format:</p>
 * <pre>
 * [1-byte header marker: 0x00] [4-byte big-endian length] [UTF-8 JSON payload]
 * </pre>
 *
 * <p>This mirrors the gRPC Length-Prefixed Message framing specification
 * while keeping the payload as human-readable JSON.</p>
 */
public class GrpcTransformer implements TransformationStrategy {

    private static final Logger logger = LoggerFactory.getLogger(GrpcTransformer.class);
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
    private static final byte GRPC_FRAME_HEADER = 0x00;

    /** {@inheritDoc} */
    @Override
    public String getSinkType() {
        return "grpc";
    }

    /**
     * Serializes the record into a gRPC-style framed binary payload.
     *
     * @param record the canonical record to serialize
     * @return framed binary payload: [0x00][4-byte length][JSON bytes]
     * @throws Exception if serialization fails
     */
    @Override
    public byte[] transform(CanonicalRecord record) throws Exception {
        Map<String, Object> dataMap = new LinkedHashMap<>();
        dataMap.put("id", record.getId());
        dataMap.put("timestamp", record.getTimestamp());
        dataMap.put("payload", record.getPayload());

        byte[] jsonBytes = OBJECT_MAPPER.writeValueAsString(dataMap)
                .getBytes(StandardCharsets.UTF_8);

        // Build gRPC frame: [header byte] [4-byte length] [payload]
        ByteBuffer frame = ByteBuffer.allocate(1 + 4 + jsonBytes.length);
        frame.put(GRPC_FRAME_HEADER);
        frame.putInt(jsonBytes.length);
        frame.put(jsonBytes);

        byte[] result = frame.array();
        logger.trace("gRPC transform for record {}: {} bytes", record.getId(), result.length);
        return result;
    }
}
