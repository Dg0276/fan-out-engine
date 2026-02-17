package com.fanout.sink;

import com.fanout.metrics.MetricsManager;
import com.fanout.ratelimit.RateLimiterManager;
import com.fanout.retry.RetryHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Simulates a message queue publish sink with configurable latency and failure rate.
 *
 * <p>Behavior:</p>
 * <ul>
 *   <li>Latency: random 2–15ms sleep per send</li>
 *   <li>Failure rate: 2% random failure</li>
 * </ul>
 */
public class MqSinkWorker extends SinkWorker {

    private static final Logger logger = LoggerFactory.getLogger(MqSinkWorker.class);
    private static final double FAILURE_RATE = 0.02;
    private static final int MIN_LATENCY_MS = 2;
    private static final int MAX_LATENCY_MS = 15;

    /**
     * Constructs an MQ sink worker.
     *
     * @param queueSize          bounded queue capacity
     * @param rateLimiterManager rate limiter for throughput control
     * @param retryHandler       retry handler for resilient sends
     * @param metricsManager     metrics tracker
     */
    public MqSinkWorker(int queueSize, RateLimiterManager rateLimiterManager,
                        RetryHandler retryHandler, MetricsManager metricsManager) {
        super("mq", queueSize, rateLimiterManager, retryHandler, metricsManager);
    }

    /**
     * Simulates publishing a message to a queue with random latency and probabilistic failure.
     *
     * @param payload  the XML-serialized payload bytes
     * @param recordId the record identifier for logging
     * @throws Exception if the simulated send fails
     */
    @Override
    protected void send(byte[] payload, String recordId) throws Exception {
        // Simulate network I/O latency
        Thread.sleep(MIN_LATENCY_MS + random.nextInt(MAX_LATENCY_MS - MIN_LATENCY_MS + 1));

        // Simulate random failure
        simulateFailure(FAILURE_RATE);

        logger.debug("[MQ] Published to topic: record {} ({} bytes)", recordId, payload.length);
    }
}
