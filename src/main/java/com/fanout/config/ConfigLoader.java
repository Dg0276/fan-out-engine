package com.fanout.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.yaml.snakeyaml.Yaml;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

/**
 * Loads, parses, and validates the {@code application.yaml} configuration file
 * using SnakeYAML.
 *
 * <p>Validation rules enforced:</p>
 * <ul>
 *   <li>The configuration file must exist on disk.</li>
 *   <li>At least one sink must be enabled.</li>
 *   <li>Every enabled sink must have a positive rate limit.</li>
 * </ul>
 */
public class ConfigLoader {

    private static final Logger logger = LoggerFactory.getLogger(ConfigLoader.class);

    /**
     * Loads and validates the application configuration from the given YAML file path.
     *
     * @param filePath path to the YAML configuration file
     * @return a fully populated and validated {@link AppConfig} instance
     * @throws IllegalStateException if the file is missing or config validation fails
     */
    public static AppConfig load(String filePath) {
        logger.info("Loading configuration from: {}", filePath);

        Path configPath = Path.of(filePath);
        if (!Files.exists(configPath)) {
            throw new IllegalStateException("Configuration file not found: " + filePath);
        }

        AppConfig config;
        try (InputStream inputStream = Files.newInputStream(configPath)) {
            Yaml yaml = new Yaml();
            Map<String, Object> rawMap = yaml.load(inputStream);
            config = mapToConfig(rawMap);
        } catch (IOException exception) {
            throw new IllegalStateException("Failed to read configuration file: " + filePath, exception);
        }

        validate(config);
        logger.info("Configuration loaded and validated successfully");
        return config;
    }

    /**
     * Manually maps the raw YAML map to an {@link AppConfig} object.
     * SnakeYAML loads YAML as nested Maps; this method walks the tree.
     */
    @SuppressWarnings("unchecked")
    private static AppConfig mapToConfig(Map<String, Object> raw) {
        AppConfig config = new AppConfig();

        // --- Input ---
        Map<String, Object> inputMap = (Map<String, Object>) raw.get("input");
        if (inputMap != null) {
            AppConfig.InputConfig inputConfig = new AppConfig.InputConfig();
            inputConfig.setFilePath((String) inputMap.get("filePath"));
            inputConfig.setFormat((String) inputMap.get("format"));
            config.setInput(inputConfig);
        }

        // --- Sinks ---
        Map<String, Object> sinksMap = (Map<String, Object>) raw.get("sinks");
        if (sinksMap != null) {
            java.util.LinkedHashMap<String, AppConfig.SinkConfig> sinks = new java.util.LinkedHashMap<>();
            for (Map.Entry<String, Object> entry : sinksMap.entrySet()) {
                Map<String, Object> sinkRaw = (Map<String, Object>) entry.getValue();
                AppConfig.SinkConfig sinkConfig = new AppConfig.SinkConfig();
                sinkConfig.setEnabled((Boolean) sinkRaw.getOrDefault("enabled", false));
                sinkConfig.setRateLimit(((Number) sinkRaw.getOrDefault("rateLimit", 0)).intValue());
                sinkConfig.setQueueSize(((Number) sinkRaw.getOrDefault("queueSize", 1000)).intValue());
                sinks.put(entry.getKey(), sinkConfig);
            }
            config.setSinks(sinks);
        }

        // --- Thread Pool ---
        Map<String, Object> threadPoolMap = (Map<String, Object>) raw.get("threadPool");
        if (threadPoolMap != null) {
            AppConfig.ThreadPoolConfig threadPoolConfig = new AppConfig.ThreadPoolConfig();
            threadPoolConfig.setSize(((Number) threadPoolMap.getOrDefault("size", 100)).intValue());
            config.setThreadPool(threadPoolConfig);
        }

        // --- Retry ---
        Map<String, Object> retryMap = (Map<String, Object>) raw.get("retry");
        if (retryMap != null) {
            AppConfig.RetryConfig retryConfig = new AppConfig.RetryConfig();
            retryConfig.setMaxAttempts(((Number) retryMap.getOrDefault("maxAttempts", 3)).intValue());
            retryConfig.setInitialDelayMs(((Number) retryMap.getOrDefault("initialDelayMs", 100)).longValue());
            retryConfig.setBackoffMultiplier(((Number) retryMap.getOrDefault("backoffMultiplier", 3)).intValue());
            config.setRetry(retryConfig);
        }

        // --- Metrics ---
        Map<String, Object> metricsMap = (Map<String, Object>) raw.get("metrics");
        if (metricsMap != null) {
            AppConfig.MetricsConfig metricsConfig = new AppConfig.MetricsConfig();
            metricsConfig.setReportIntervalSeconds(
                    ((Number) metricsMap.getOrDefault("reportIntervalSeconds", 5)).intValue());
            config.setMetrics(metricsConfig);
        }

        return config;
    }

    /**
     * Validates the loaded configuration, throwing {@link IllegalStateException}
     * if any rule is violated.
     *
     * @param config the configuration to validate
     */
    private static void validate(AppConfig config) {
        if (config.getInput() == null || config.getInput().getFilePath() == null) {
            throw new IllegalStateException("input.filePath must be specified in configuration");
        }

        if (config.getSinks() == null || config.getSinks().isEmpty()) {
            throw new IllegalStateException("At least one sink must be configured");
        }

        boolean anyEnabled = false;
        for (Map.Entry<String, AppConfig.SinkConfig> entry : config.getSinks().entrySet()) {
            String sinkName = entry.getKey();
            AppConfig.SinkConfig sinkConfig = entry.getValue();
            if (sinkConfig.isEnabled()) {
                anyEnabled = true;
                if (sinkConfig.getRateLimit() <= 0) {
                    throw new IllegalStateException(
                            "Enabled sink '" + sinkName + "' must have a rateLimit > 0, got: "
                                    + sinkConfig.getRateLimit());
                }
            }
        }

        if (!anyEnabled) {
            throw new IllegalStateException(
                    "At least one sink must be enabled in the configuration");
        }

        logger.debug("Validation passed — {} sink(s) enabled",
                config.getSinks().values().stream().filter(AppConfig.SinkConfig::isEnabled).count());
    }
}
