package com.fanout.transformation;

import com.fanout.model.CanonicalRecord;

/**
 * Strategy interface for transforming a {@link CanonicalRecord} into the wire format
 * required by a specific downstream sink.
 *
 * <p>Implementations must be stateless and thread-safe, as the same strategy instance
 * is shared across multiple virtual threads in the fan-out dispatcher.</p>
 */
public interface TransformationStrategy {

    /**
     * Returns the identifier of the sink type this strategy targets.
     *
     * @return sink type key (e.g., "rest", "grpc", "mq", "wideDb")
     */
    String getSinkType();

    /**
     * Transforms a canonical record into its serialized wire-format byte array.
     *
     * @param record the canonical record to transform
     * @return serialized bytes ready for the downstream sink
     * @throws Exception if serialization fails
     */
    byte[] transform(CanonicalRecord record) throws Exception;
}
