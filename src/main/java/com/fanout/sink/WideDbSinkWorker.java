package com.fanout.sink;

import com.fanout.metrics.MetricsManager;
import com.fanout.ratelimit.RateLimiterManager;
import com.fanout.retry.RetryHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Simulates a wide-column database async upsert sink with configurable latency
 * and failure rate.
 *
 * <p>Behavior:</p>
 * <ul>
 *   <li>Latency: random 1–10ms sleep per send</li>
 *   <li>Failure rate: 1% random failure</li>
 * </ul>
 */
public class WideDbSinkWorker extends SinkWorker {

    private static final Logger logger = LoggerFactory.getLogger(WideDbSinkWorker.class);
    private static final double FAILURE_RATE = 0.01;
    private static final int MIN_LATENCY_MS = 1;
    private static final int MAX_LATENCY_MS = 10;

    /**
     * Constructs a Wide-Column DB sink worker.
     *
     * @param queueSize          bounded queue capacity
     * @param rateLimiterManager rate limiter for throughput control
     * @param retryHandler       retry handler for resilient sends
     * @param metricsManager     metrics tracker
     */
    public WideDbSinkWorker(int queueSize, RateLimiterManager rateLimiterManager,
                            RetryHandler retryHandler, MetricsManager metricsManager) {
        super("wideDb", queueSize, rateLimiterManager, retryHandler, metricsManager);
    }

    /**
     * Simulates a wide-column DB async upsert with random latency and probabilistic failure.
     *
     * @param payload  the Avro-serialized payload bytes
     * @param recordId the record identifier for logging
     * @throws Exception if the simulated send fails
     */
    @Override
    protected void send(byte[] payload, String recordId) throws Exception {
        // Simulate database I/O latency
        Thread.sleep(MIN_LATENCY_MS + random.nextInt(MAX_LATENCY_MS - MIN_LATENCY_MS + 1));

        // Simulate random failure
        simulateFailure(FAILURE_RATE);

        logger.debug("[WideDB] Async UPSERT completed for record {} ({} bytes)",
                recordId, payload.length);
    }
}
