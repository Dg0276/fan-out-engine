package com.fanout.factory;

import com.fanout.config.AppConfig;
import com.fanout.metrics.MetricsManager;
import com.fanout.ratelimit.RateLimiterManager;
import com.fanout.retry.RetryHandler;
import com.fanout.sink.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Factory that creates and returns all enabled sink workers based on the
 * application configuration.
 *
 * <p>Each sink worker is initialized with its configured queue size, and is
 * wired up with the shared {@link RateLimiterManager}, {@link RetryHandler},
 * and {@link MetricsManager}.</p>
 */
public class SinkFactory {

    private static final Logger logger = LoggerFactory.getLogger(SinkFactory.class);

    private final AppConfig config;
    private final RateLimiterManager rateLimiterManager;
    private final RetryHandler retryHandler;
    private final MetricsManager metricsManager;

    /**
     * Constructs the sink factory with shared infrastructure dependencies.
     *
     * @param config             application configuration
     * @param rateLimiterManager shared rate limiter manager
     * @param retryHandler       shared retry handler
     * @param metricsManager     shared metrics manager
     */
    public SinkFactory(AppConfig config, RateLimiterManager rateLimiterManager,
                       RetryHandler retryHandler, MetricsManager metricsManager) {
        this.config = config;
        this.rateLimiterManager = rateLimiterManager;
        this.retryHandler = retryHandler;
        this.metricsManager = metricsManager;
    }

    /**
     * Creates and returns a map of all enabled sink workers, keyed by sink type.
     *
     * <p>Only sinks marked as {@code enabled: true} in the configuration are created.
     * Each worker is fully initialized but not yet started.</p>
     *
     * @return map of sink type to initialized {@link SinkWorker}
     */
    public Map<String, SinkWorker> createSinkWorkers() {
        Map<String, SinkWorker> workers = new LinkedHashMap<>();

        for (Map.Entry<String, AppConfig.SinkConfig> entry : config.getSinks().entrySet()) {
            String sinkType = entry.getKey();
            AppConfig.SinkConfig sinkConfig = entry.getValue();

            if (!sinkConfig.isEnabled()) {
                logger.info("Skipping disabled sink: {}", sinkType);
                continue;
            }

            SinkWorker worker = createWorker(sinkType, sinkConfig.getQueueSize());
            workers.put(sinkType, worker);
            logger.info("Created sink worker: {} (queue size: {})", sinkType, sinkConfig.getQueueSize());
        }

        logger.info("SinkFactory created {} enabled sink workers: {}", workers.size(), workers.keySet());
        return workers;
    }

    /**
     * Creates a specific sink worker based on the sink type identifier.
     *
     * @param sinkType  the sink type (rest, grpc, mq, wideDb)
     * @param queueSize the bounded queue capacity
     * @return the created sink worker
     * @throws IllegalArgumentException if the sink type is unknown
     */
    private SinkWorker createWorker(String sinkType, int queueSize) {
        return switch (sinkType) {
            case "rest" -> new RestSinkWorker(queueSize, rateLimiterManager, retryHandler, metricsManager);
            case "grpc" -> new GrpcSinkWorker(queueSize, rateLimiterManager, retryHandler, metricsManager);
            case "mq" -> new MqSinkWorker(queueSize, rateLimiterManager, retryHandler, metricsManager);
            case "wideDb" -> new WideDbSinkWorker(queueSize, rateLimiterManager, retryHandler, metricsManager);
            default -> throw new IllegalArgumentException("Unknown sink type: " + sinkType);
        };
    }
}
