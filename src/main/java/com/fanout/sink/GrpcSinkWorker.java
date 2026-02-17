package com.fanout.sink;

import com.fanout.metrics.MetricsManager;
import com.fanout.ratelimit.RateLimiterManager;
import com.fanout.retry.RetryHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Simulates a gRPC streaming RPC sink with configurable latency and failure rate.
 *
 * <p>Behavior:</p>
 * <ul>
 *   <li>Latency: random 5–30ms sleep per send</li>
 *   <li>Failure rate: 3% random failure</li>
 * </ul>
 */
public class GrpcSinkWorker extends SinkWorker {

    private static final Logger logger = LoggerFactory.getLogger(GrpcSinkWorker.class);
    private static final double FAILURE_RATE = 0.03;
    private static final int MIN_LATENCY_MS = 5;
    private static final int MAX_LATENCY_MS = 30;

    /**
     * Constructs a gRPC sink worker.
     *
     * @param queueSize          bounded queue capacity
     * @param rateLimiterManager rate limiter for throughput control
     * @param retryHandler       retry handler for resilient sends
     * @param metricsManager     metrics tracker
     */
    public GrpcSinkWorker(int queueSize, RateLimiterManager rateLimiterManager,
                          RetryHandler retryHandler, MetricsManager metricsManager) {
        super("grpc", queueSize, rateLimiterManager, retryHandler, metricsManager);
    }

    /**
     * Simulates a gRPC streaming send with random latency and probabilistic failure.
     *
     * @param payload  the gRPC-framed payload bytes
     * @param recordId the record identifier for logging
     * @throws Exception if the simulated send fails
     */
    @Override
    protected void send(byte[] payload, String recordId) throws Exception {
        // Simulate network I/O latency
        Thread.sleep(MIN_LATENCY_MS + random.nextInt(MAX_LATENCY_MS - MIN_LATENCY_MS + 1));

        // Simulate random failure
        simulateFailure(FAILURE_RATE);

        logger.debug("[gRPC] Stream RPC sent record {} ({} bytes)", recordId, payload.length);
    }
}
