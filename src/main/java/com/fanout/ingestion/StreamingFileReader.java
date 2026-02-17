package com.fanout.ingestion;

import com.fanout.config.AppConfig;
import com.fanout.model.CanonicalRecord;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.FileInputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Streaming file reader that ingests records line-by-line without loading the entire file
 * into memory, enabling processing of files up to 100 GB while keeping heap usage under 512 MB.
 *
 * <p>Supports three input formats configured via {@code application.yaml}:</p>
 * <ul>
 *   <li><b>CSV</b> — {@code id,timestamp,key1=val1;key2=val2}</li>
 *   <li><b>JSONL</b> — one JSON object per line</li>
 *   <li><b>FIXED_WIDTH</b> — positional fields (0-10=id, 11-30=timestamp, 31+=payload)</li>
 * </ul>
 *
 * <p>Backpressure is handled automatically: {@link BlockingQueue#put} blocks when
 * the downstream queue is full, throttling the reader without busy-wait loops.</p>
 */
public class StreamingFileReader implements Runnable {

    private static final Logger logger = LoggerFactory.getLogger(StreamingFileReader.class);
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    private final AppConfig.InputConfig inputConfig;
    private final BlockingQueue<CanonicalRecord> mainQueue;
    private final AtomicLong linesRead = new AtomicLong(0);
    private final AtomicLong linesSkipped = new AtomicLong(0);

    /**
     * Constructs a new streaming file reader.
     *
     * @param inputConfig input configuration specifying file path and format
     * @param mainQueue   bounded blocking queue for backpressure-aware record delivery
     */
    public StreamingFileReader(AppConfig.InputConfig inputConfig,
                               BlockingQueue<CanonicalRecord> mainQueue) {
        this.inputConfig = inputConfig;
        this.mainQueue = mainQueue;
    }

    /**
     * Reads the configured input file line-by-line, converts each line to a
     * {@link CanonicalRecord}, and pushes it into the main queue. On completion,
     * a poison-pill sentinel is placed into the queue to signal end-of-stream.
     */
    @Override
    public void run() {
        Thread.currentThread().setName("file-reader");
        String filePath = inputConfig.getFilePath();
        String format = inputConfig.getFormat().toUpperCase();
        logger.info("Starting file ingestion: path={}, format={}", filePath, format);

        try (BufferedReader reader = new BufferedReader(
                new InputStreamReader(new FileInputStream(filePath), StandardCharsets.UTF_8))) {

            String line;
            boolean isFirstLine = true;

            while ((line = reader.readLine()) != null) {
                // Skip CSV header row
                if (isFirstLine && "CSV".equals(format)) {
                    isFirstLine = false;
                    logger.debug("Skipping CSV header line");
                    continue;
                }
                isFirstLine = false;

                if (line.isBlank()) {
                    continue;
                }

                try {
                    CanonicalRecord record = parseLine(line, format);
                    if (record != null) {
                        // Backpressure: put() blocks when mainQueue is full
                        mainQueue.put(record);
                        linesRead.incrementAndGet();
                    }
                } catch (Exception parseException) {
                    linesSkipped.incrementAndGet();
                    logger.warn("Skipping malformed line {}: {} — Error: {}",
                            linesRead.get() + linesSkipped.get(), line, parseException.getMessage());
                }
            }

        } catch (Exception ioException) {
            logger.error("Fatal error reading file: {}", ioException.getMessage(), ioException);
        } finally {
            // Place poison pill to signal end-of-stream to the dispatcher
            try {
                mainQueue.put(CanonicalRecord.poisonPill());
                logger.info("File ingestion complete — lines read: {}, lines skipped: {}",
                        linesRead.get(), linesSkipped.get());
            } catch (InterruptedException interruptException) {
                Thread.currentThread().interrupt();
                logger.error("Interrupted while placing poison pill");
            }
        }
    }

    /**
     * Parses a single line into a {@link CanonicalRecord} based on the configured format.
     *
     * @param line   the raw text line
     * @param format the file format (CSV, JSONL, FIXED_WIDTH)
     * @return parsed record, or {@code null} if the line cannot be parsed
     * @throws Exception if parsing fails
     */
    private CanonicalRecord parseLine(String line, String format) throws Exception {
        return switch (format) {
            case "CSV" -> parseCsvLine(line);
            case "JSONL" -> parseJsonlLine(line);
            case "FIXED_WIDTH" -> parseFixedWidthLine(line);
            default -> throw new IllegalArgumentException("Unsupported format: " + format);
        };
    }

    /**
     * Parses a CSV line in the format: {@code id,timestamp,key1=val1;key2=val2}.
     */
    private CanonicalRecord parseCsvLine(String line) {
        String[] parts = line.split(",", 3);
        if (parts.length < 3) {
            throw new IllegalArgumentException("CSV line must have at least 3 fields: " + line);
        }

        String id = parts[0].trim();
        String timestamp = parts[1].trim();
        String payloadStr = parts[2].trim();

        Map<String, Object> payload = parseKeyValuePayload(payloadStr);
        return new CanonicalRecord(id, timestamp, payload);
    }

    /**
     * Parses a JSONL line — each line is a complete JSON object.
     */
    @SuppressWarnings("unchecked")
    private CanonicalRecord parseJsonlLine(String line) throws Exception {
        Map<String, Object> jsonMap = OBJECT_MAPPER.readValue(line,
                new TypeReference<Map<String, Object>>() {});

        String id = String.valueOf(jsonMap.get("id"));
        String timestamp = String.valueOf(jsonMap.get("timestamp"));
        Object payloadObj = jsonMap.get("payload");

        Map<String, Object> payload;
        if (payloadObj instanceof Map) {
            payload = (Map<String, Object>) payloadObj;
        } else {
            payload = new LinkedHashMap<>();
            payload.put("data", payloadObj);
        }

        return new CanonicalRecord(id, timestamp, payload);
    }

    /**
     * Parses a fixed-width line: positions 0–10 = id, 11–30 = timestamp, 31+ = payload.
     */
    private CanonicalRecord parseFixedWidthLine(String line) {
        if (line.length() < 31) {
            throw new IllegalArgumentException("Fixed-width line too short: " + line.length());
        }

        String id = line.substring(0, 11).trim();
        String timestamp = line.substring(11, 31).trim();
        String payloadStr = line.substring(31).trim();

        Map<String, Object> payload = parseKeyValuePayload(payloadStr);
        return new CanonicalRecord(id, timestamp, payload);
    }

    /**
     * Parses a semicolon-delimited key=value string into a Map.
     *
     * @param payloadStr string like {@code "key1=val1;key2=val2"}
     * @return parsed map
     */
    private Map<String, Object> parseKeyValuePayload(String payloadStr) {
        Map<String, Object> payload = new LinkedHashMap<>();
        if (payloadStr == null || payloadStr.isBlank()) {
            return payload;
        }
        String[] pairs = payloadStr.split(";");
        for (String pair : pairs) {
            String[] keyValue = pair.split("=", 2);
            if (keyValue.length == 2) {
                payload.put(keyValue[0].trim(), keyValue[1].trim());
            }
        }
        return payload;
    }

    /** @return total lines successfully read */
    public long getLinesRead() { return linesRead.get(); }

    /** @return total lines skipped due to parse errors */
    public long getLinesSkipped() { return linesSkipped.get(); }
}
