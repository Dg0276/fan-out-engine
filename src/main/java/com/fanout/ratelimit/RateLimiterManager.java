package com.fanout.ratelimit;

import com.fanout.config.AppConfig;
import com.google.common.util.concurrent.RateLimiter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Manages per-sink Guava {@link RateLimiter} instances using a token-bucket algorithm.
 *
 * <p>Each enabled sink gets its own rate limiter initialized from the configured
 * requests-per-second limit. The {@link #acquire(String)} method blocks the calling
 * virtual thread until a permit is available, providing smooth throughput control
 * without busy-wait polling.</p>
 */
@SuppressWarnings("UnstableApiUsage")
public class RateLimiterManager {

    private static final Logger logger = LoggerFactory.getLogger(RateLimiterManager.class);
    private final Map<String, RateLimiter> limiters = new ConcurrentHashMap<>();

    /**
     * Constructs the manager, creating one {@link RateLimiter} per enabled sink.
     *
     * @param config application configuration containing per-sink rate limits
     */
    public RateLimiterManager(AppConfig config) {
        for (Map.Entry<String, AppConfig.SinkConfig> entry : config.getSinks().entrySet()) {
            String sinkType = entry.getKey();
            AppConfig.SinkConfig sinkConfig = entry.getValue();
            if (sinkConfig.isEnabled()) {
                RateLimiter limiter = RateLimiter.create(sinkConfig.getRateLimit());
                limiters.put(sinkType, limiter);
                logger.info("Rate limiter created for sink '{}': {} permits/sec",
                        sinkType, sinkConfig.getRateLimit());
            }
        }
    }

    /**
     * Acquires a single permit from the rate limiter for the specified sink.
     * Blocks the calling thread until a permit is available.
     *
     * @param sinkType the sink type identifier
     * @throws IllegalArgumentException if no rate limiter exists for the given sink type
     */
    public void acquire(String sinkType) {
        RateLimiter limiter = limiters.get(sinkType);
        if (limiter == null) {
            throw new IllegalArgumentException("No rate limiter configured for sink: " + sinkType);
        }
        limiter.acquire();
    }

    /**
     * Returns the current configured rate for the specified sink.
     *
     * @param sinkType the sink type identifier
     * @return the rate in permits per second
     */
    public double getRate(String sinkType) {
        RateLimiter limiter = limiters.get(sinkType);
        if (limiter == null) {
            return 0.0;
        }
        return limiter.getRate();
    }
}
