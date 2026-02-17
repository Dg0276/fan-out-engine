package com.fanout.model;

import java.util.Collections;
import java.util.Map;

/**
 * The single canonical data model used throughout the entire fan-out pipeline.
 *
 * <p>Every record ingested from the input file is converted into a {@code CanonicalRecord}
 * before being dispatched to transformation strategies and downstream sinks.</p>
 *
 * <p>A special "poison pill" sentinel instance is used to signal end-of-stream
 * across bounded blocking queues, enabling graceful shutdown propagation.</p>
 */
public class CanonicalRecord {

    private String id;
    private String timestamp;
    private Map<String, Object> payload;
    private boolean poisonPill;

    /**
     * Default no-arg constructor.
     */
    public CanonicalRecord() {
        this.poisonPill = false;
    }

    /**
     * Constructs a fully populated canonical record.
     *
     * @param id        unique record identifier
     * @param timestamp ISO-8601 timestamp of the record
     * @param payload   key-value payload data
     */
    public CanonicalRecord(String id, String timestamp, Map<String, Object> payload) {
        this.id = id;
        this.timestamp = timestamp;
        this.payload = payload;
        this.poisonPill = false;
    }

    /**
     * Creates a poison-pill sentinel record used to signal end-of-stream.
     *
     * <p>Workers receiving this record must stop processing and propagate shutdown
     * to downstream consumers.</p>
     *
     * @return a new sentinel {@code CanonicalRecord} with {@code poisonPill = true}
     */
    public static CanonicalRecord poisonPill() {
        CanonicalRecord sentinel = new CanonicalRecord();
        sentinel.poisonPill = true;
        sentinel.id = "__POISON_PILL__";
        sentinel.timestamp = "";
        sentinel.payload = Collections.emptyMap();
        return sentinel;
    }

    /** @return unique record identifier */
    public String getId() { return id; }
    /** @param id unique record identifier */
    public void setId(String id) { this.id = id; }

    /** @return ISO-8601 timestamp of the record */
    public String getTimestamp() { return timestamp; }
    /** @param timestamp ISO-8601 timestamp */
    public void setTimestamp(String timestamp) { this.timestamp = timestamp; }

    /** @return key-value payload data */
    public Map<String, Object> getPayload() { return payload; }
    /** @param payload key-value payload data */
    public void setPayload(Map<String, Object> payload) { this.payload = payload; }

    /** @return {@code true} if this record is the poison-pill shutdown sentinel */
    public boolean isPoisonPill() { return poisonPill; }
    /** @param poisonPill marks this record as the poison-pill sentinel */
    public void setPoisonPill(boolean poisonPill) { this.poisonPill = poisonPill; }

    @Override
    public String toString() {
        if (poisonPill) {
            return "CanonicalRecord{POISON_PILL}";
        }
        return "CanonicalRecord{id='" + id + "', timestamp='" + timestamp
                + "', payload=" + payload + '}';
    }
}
