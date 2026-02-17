package com.fanout.config;

import java.util.Map;

/**
 * Root application configuration POJO that maps directly to {@code application.yaml}.
 *
 * <p>Contains nested configuration classes for input file settings, per-sink tuning,
 * retry policies, thread pool sizing, and metrics reporting intervals.</p>
 */
public class AppConfig {

    private InputConfig input;
    private Map<String, SinkConfig> sinks;
    private ThreadPoolConfig threadPool;
    private RetryConfig retry;
    private MetricsConfig metrics;

    /** @return the input file configuration */
    public InputConfig getInput() { return input; }
    /** @param input the input file configuration */
    public void setInput(InputConfig input) { this.input = input; }

    /** @return map of sink name to its configuration */
    public Map<String, SinkConfig> getSinks() { return sinks; }
    /** @param sinks map of sink name to its configuration */
    public void setSinks(Map<String, SinkConfig> sinks) { this.sinks = sinks; }

    /** @return the thread pool configuration */
    public ThreadPoolConfig getThreadPool() { return threadPool; }
    /** @param threadPool the thread pool configuration */
    public void setThreadPool(ThreadPoolConfig threadPool) { this.threadPool = threadPool; }

    /** @return the retry policy configuration */
    public RetryConfig getRetry() { return retry; }
    /** @param retry the retry policy configuration */
    public void setRetry(RetryConfig retry) { this.retry = retry; }

    /** @return the metrics reporting configuration */
    public MetricsConfig getMetrics() { return metrics; }
    /** @param metrics the metrics reporting configuration */
    public void setMetrics(MetricsConfig metrics) { this.metrics = metrics; }

    // ───────────────────────── Inner Classes ─────────────────────────

    /**
     * Configuration for the input file to be ingested.
     */
    public static class InputConfig {
        private String filePath;
        private String format;

        /** @return path to the input file */
        public String getFilePath() { return filePath; }
        /** @param filePath path to the input file */
        public void setFilePath(String filePath) { this.filePath = filePath; }

        /** @return the file format (CSV, JSONL, FIXED_WIDTH) */
        public String getFormat() { return format; }
        /** @param format the file format */
        public void setFormat(String format) { this.format = format; }
    }

    /**
     * Per-sink configuration controlling enablement, rate limiting, and queue sizing.
     */
    public static class SinkConfig {
        private boolean enabled;
        private int rateLimit;
        private int queueSize;

        /** @return whether this sink is enabled */
        public boolean isEnabled() { return enabled; }
        /** @param enabled whether this sink is enabled */
        public void setEnabled(boolean enabled) { this.enabled = enabled; }

        /** @return maximum requests per second for this sink */
        public int getRateLimit() { return rateLimit; }
        /** @param rateLimit maximum requests per second */
        public void setRateLimit(int rateLimit) { this.rateLimit = rateLimit; }

        /** @return bounded queue capacity for this sink */
        public int getQueueSize() { return queueSize; }
        /** @param queueSize bounded queue capacity */
        public void setQueueSize(int queueSize) { this.queueSize = queueSize; }
    }

    /**
     * Thread pool sizing configuration.
     */
    public static class ThreadPoolConfig {
        private int size;

        /** @return thread pool size */
        public int getSize() { return size; }
        /** @param size thread pool size */
        public void setSize(int size) { this.size = size; }
    }

    /**
     * Retry policy configuration with exponential backoff parameters.
     */
    public static class RetryConfig {
        private int maxAttempts;
        private long initialDelayMs;
        private int backoffMultiplier;

        /** @return maximum number of retry attempts */
        public int getMaxAttempts() { return maxAttempts; }
        /** @param maxAttempts maximum number of retry attempts */
        public void setMaxAttempts(int maxAttempts) { this.maxAttempts = maxAttempts; }

        /** @return initial delay in milliseconds before first retry */
        public long getInitialDelayMs() { return initialDelayMs; }
        /** @param initialDelayMs initial delay in milliseconds */
        public void setInitialDelayMs(long initialDelayMs) { this.initialDelayMs = initialDelayMs; }

        /** @return multiplier applied to delay between successive retries */
        public int getBackoffMultiplier() { return backoffMultiplier; }
        /** @param backoffMultiplier multiplier for exponential backoff */
        public void setBackoffMultiplier(int backoffMultiplier) { this.backoffMultiplier = backoffMultiplier; }
    }

    /**
     * Metrics reporting configuration.
     */
    public static class MetricsConfig {
        private int reportIntervalSeconds;

        /** @return interval in seconds between metrics reports */
        public int getReportIntervalSeconds() { return reportIntervalSeconds; }
        /** @param reportIntervalSeconds interval in seconds */
        public void setReportIntervalSeconds(int reportIntervalSeconds) { this.reportIntervalSeconds = reportIntervalSeconds; }
    }
}
