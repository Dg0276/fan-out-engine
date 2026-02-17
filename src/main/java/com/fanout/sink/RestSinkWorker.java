package com.fanout.sink;

import com.fanout.metrics.MetricsManager;
import com.fanout.ratelimit.RateLimiterManager;
import com.fanout.retry.RetryHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Simulates an HTTP/2 REST POST sink with configurable latency and failure rate.
 *
 * <p>Behavior:</p>
 * <ul>
 *   <li>Latency: random 20–80ms sleep per send</li>
 *   <li>Failure rate: 5% random failure</li>
 * </ul>
 */
public class RestSinkWorker extends SinkWorker {

    private static final Logger logger = LoggerFactory.getLogger(RestSinkWorker.class);
    private static final double FAILURE_RATE = 0.05;
    private static final int MIN_LATENCY_MS = 20;
    private static final int MAX_LATENCY_MS = 80;

    /**
     * Constructs a REST sink worker.
     *
     * @param queueSize          bounded queue capacity
     * @param rateLimiterManager rate limiter for throughput control
     * @param retryHandler       retry handler for resilient sends
     * @param metricsManager     metrics tracker
     */
    public RestSinkWorker(int queueSize, RateLimiterManager rateLimiterManager,
                          RetryHandler retryHandler, MetricsManager metricsManager) {
        super("rest", queueSize, rateLimiterManager, retryHandler, metricsManager);
    }

    /**
     * Simulates an HTTP/2 POST request with random latency and probabilistic failure.
     *
     * @param payload  the JSON-serialized payload bytes
     * @param recordId the record identifier for logging
     * @throws Exception if the simulated send fails
     */
    @Override
    protected void send(byte[] payload, String recordId) throws Exception {
        // Simulate network I/O latency
        Thread.sleep(MIN_LATENCY_MS + random.nextInt(MAX_LATENCY_MS - MIN_LATENCY_MS + 1));

        // Simulate random failure
        simulateFailure(FAILURE_RATE);

        logger.debug("[REST] Sent record {} → 200 OK ({} bytes)", recordId, payload.length);
    }
}
