package com.fanout.retry;

import com.fanout.config.AppConfig;
import com.fanout.dlq.DeadLetterQueue;
import com.fanout.metrics.MetricsManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Handles retry logic with exponential backoff for failed sink operations.
 *
 * <p>Retry schedule with default configuration (maxAttempts=3, initialDelay=100ms,
 * backoffMultiplier=3):</p>
 * <ol>
 *   <li>Attempt 1 → fail → wait 100ms</li>
 *   <li>Attempt 2 → fail → wait 300ms</li>
 *   <li>Attempt 3 → fail → send to DLQ</li>
 * </ol>
 *
 * <p>All retries are performed within the calling virtual thread, preserving
 * backpressure semantics.</p>
 */
public class RetryHandler {

    private static final Logger logger = LoggerFactory.getLogger(RetryHandler.class);

    private final AppConfig.RetryConfig config;
    private final MetricsManager metricsManager;
    private final DeadLetterQueue dlq;

    /**
     * Constructs a new retry handler.
     *
     * @param config         retry policy configuration
     * @param metricsManager metrics manager for recording retry/failure events
     * @param dlq            dead letter queue for records that exhaust all retries
     */
    public RetryHandler(AppConfig.RetryConfig config, MetricsManager metricsManager,
                        DeadLetterQueue dlq) {
        this.config = config;
        this.metricsManager = metricsManager;
        this.dlq = dlq;
    }

    /**
     * Executes the given send operation with exponential backoff retry.
     *
     * <p>If all retry attempts are exhausted, the record is written to the
     * {@link DeadLetterQueue} and a failure is recorded in metrics.</p>
     *
     * @param sinkType       the sink type for logging and metrics
     * @param recordId       the record identifier for logging and DLQ
     * @param payload        the serialized payload bytes
     * @param sendOperation  the send operation to execute (may throw)
     */
    public void executeWithRetry(String sinkType, String recordId, byte[] payload,
                                 ThrowingConsumer<byte[]> sendOperation) {
        int attempt = 0;
        long delayMs = config.getInitialDelayMs();

        while (attempt < config.getMaxAttempts()) {
            try {
                sendOperation.accept(payload);
                return; // Success — exit immediately
            } catch (Exception exception) {
                attempt++;
                metricsManager.recordRetry(sinkType);
                logger.warn("[RETRY] Attempt {}/{} failed for record {} on sink {}: {}",
                        attempt, config.getMaxAttempts(), recordId, sinkType,
                        exception.getMessage());

                if (attempt < config.getMaxAttempts()) {
                    try {
                        Thread.sleep(delayMs);
                    } catch (InterruptedException interruptException) {
                        Thread.currentThread().interrupt();
                        logger.error("Retry sleep interrupted for record {} on sink {}",
                                recordId, sinkType);
                        break;
                    }
                    delayMs *= config.getBackoffMultiplier();
                }
            }
        }

        // All retries exhausted — send to Dead Letter Queue
        dlq.write(recordId, sinkType, "Max retries exceeded", config.getMaxAttempts());
        metricsManager.recordFailure(sinkType);
        logger.error("[DLQ] Record {} exhausted all {} retries on sink {} — written to DLQ",
                recordId, config.getMaxAttempts(), sinkType);
    }

    /**
     * A functional interface that accepts a value and may throw a checked exception.
     *
     * @param <T> the type of the input
     */
    @FunctionalInterface
    public interface ThrowingConsumer<T> {
        /**
         * Accepts the given value, potentially throwing an exception.
         *
         * @param value the input value
         * @throws Exception if the operation fails
         */
        void accept(T value) throws Exception;
    }
}
