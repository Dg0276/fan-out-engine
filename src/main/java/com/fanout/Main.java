package com.fanout;

import com.fanout.config.AppConfig;
import com.fanout.config.ConfigLoader;
import com.fanout.dlq.DeadLetterQueue;
import com.fanout.factory.SinkFactory;
import com.fanout.factory.TransformerFactory;
import com.fanout.ingestion.StreamingFileReader;
import com.fanout.metrics.MetricsManager;
import com.fanout.model.CanonicalRecord;
import com.fanout.orchestrator.FanOutOrchestrator;
import com.fanout.ratelimit.RateLimiterManager;
import com.fanout.retry.RetryHandler;
import com.fanout.sink.SinkWorker;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Main entry point for the High-Throughput Fan-Out Engine.
 *
 * <p>Orchestrates all phases of the pipeline in sequence:</p>
 * <ol>
 *   <li>Load and validate configuration (Phase 1)</li>
 *   <li>Initialize infrastructure: metrics, DLQ, rate limiters, retry handler</li>
 *   <li>Create transformation and sink factories</li>
 *   <li>Start sink workers in virtual threads (Phase 5)</li>
 *   <li>Start file reader in a virtual thread (Phase 2)</li>
 *   <li>Start fan-out dispatcher in a virtual thread (Phase 5)</li>
 *   <li>Wait for completion, then run graceful shutdown (Phase 12)</li>
 * </ol>
 *
 * <p>A JVM shutdown hook is registered to handle Ctrl+C graceful shutdown.</p>
 */
public class Main {

    private static final Logger logger = LoggerFactory.getLogger(Main.class);
    private static final AtomicBoolean shutdownInitiated = new AtomicBoolean(false);

    /**
     * Application entry point.
     *
     * @param args command-line arguments (unused)
     * @throws Exception if any phase fails during initialization
     */
    public static void main(String[] args) throws Exception {
        logger.info("╔════════════════════════════════════════════════╗");
        logger.info("║   High-Throughput Fan-Out Engine — Starting   ║");
        logger.info("╚════════════════════════════════════════════════╝");

        // ════════════════════════════════════════════════
        // Phase 1: Load & validate configuration
        // ════════════════════════════════════════════════
        AppConfig config = ConfigLoader.load("application.yaml");

        // ════════════════════════════════════════════════
        // Phase 1: Initialize infrastructure
        // ════════════════════════════════════════════════
        MetricsManager metrics = new MetricsManager();
        DeadLetterQueue dlq = new DeadLetterQueue("./dlq/failed_records.jsonl");
        RateLimiterManager rateLimiters = new RateLimiterManager(config);
        RetryHandler retryHandler = new RetryHandler(config.getRetry(), metrics, dlq);

        // ════════════════════════════════════════════════
        // Phase 1: Initialize factories
        // ════════════════════════════════════════════════
        TransformerFactory transformerFactory = new TransformerFactory();
        SinkFactory sinkFactory = new SinkFactory(config, rateLimiters, retryHandler, metrics);

        // ════════════════════════════════════════════════
        // Phase 2: Create main queue with bounded capacity (backpressure)
        // ════════════════════════════════════════════════
        BlockingQueue<CanonicalRecord> mainQueue = new LinkedBlockingQueue<>(10_000);

        // ════════════════════════════════════════════════
        // Phase 5: Create and start sink workers
        // ════════════════════════════════════════════════
        Map<String, SinkWorker> sinkWorkers = sinkFactory.createSinkWorkers();
        for (SinkWorker worker : sinkWorkers.values()) {
            worker.start();
        }

        // ════════════════════════════════════════════════
        // Phase 11: Start metrics reporter
        // ════════════════════════════════════════════════
        int reportInterval = config.getMetrics() != null
                ? config.getMetrics().getReportIntervalSeconds() : 5;
        metrics.startReporter(reportInterval, dlq);

        // ════════════════════════════════════════════════
        // Phase 2: Start file reader in virtual thread
        // ════════════════════════════════════════════════
        StreamingFileReader reader = new StreamingFileReader(config.getInput(), mainQueue);
        ExecutorService readerExecutor = Executors.newVirtualThreadPerTaskExecutor();
        Future<?> readerFuture = readerExecutor.submit(reader);

        // ════════════════════════════════════════════════
        // Phase 5: Start fan-out dispatcher in virtual thread
        // ════════════════════════════════════════════════
        FanOutOrchestrator orchestrator = new FanOutOrchestrator(
                mainQueue, transformerFactory, sinkWorkers, config);
        ExecutorService dispatcherExecutor = Executors.newVirtualThreadPerTaskExecutor();
        dispatcherExecutor.submit(orchestrator);

        // ════════════════════════════════════════════════
        // Phase 12: Register JVM shutdown hook for Ctrl+C
        // ════════════════════════════════════════════════
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            logger.info("Shutdown hook triggered — initiating graceful shutdown");
            gracefulShutdown(readerExecutor, dispatcherExecutor, sinkWorkers,
                    metrics, dlq, reader.getLinesRead());
        }, "shutdown-hook"));

        // ════════════════════════════════════════════════
        // Wait for pipeline completion
        // ════════════════════════════════════════════════
        logger.info("Pipeline running — waiting for file reader to complete...");

        // Wait for file reader to finish
        readerFuture.get();
        logger.info("File reader completed — waiting for dispatcher to finish...");

        // Wait for dispatcher to finish (processes poison pill)
        orchestrator.awaitCompletion();
        logger.info("Dispatcher completed — initiating graceful shutdown...");

        // Give sink workers time to drain their queues
        Thread.sleep(2000);

        // Run graceful shutdown
        gracefulShutdown(readerExecutor, dispatcherExecutor, sinkWorkers,
                metrics, dlq, reader.getLinesRead());
    }

    /**
     * Executes the graceful shutdown sequence ensuring zero data loss.
     *
     * <p>Shutdown order:</p>
     * <ol>
     *   <li>Shut down reader executor</li>
     *   <li>Shut down dispatcher executor</li>
     *   <li>Shut down each sink worker (drains queues, waits up to 60s)</li>
     *   <li>Stop metrics reporter</li>
     *   <li>Print final validation report</li>
     *   <li>Flush and close DLQ</li>
     * </ol>
     *
     * @param readerExecutor     the file reader executor
     * @param dispatcherExecutor the dispatcher executor
     * @param sinkWorkers        all sink workers
     * @param metrics            the metrics manager
     * @param dlq                the dead letter queue
     * @param recordsRead        total records read from the input file
     */
    private static void gracefulShutdown(ExecutorService readerExecutor,
                                         ExecutorService dispatcherExecutor,
                                         Map<String, SinkWorker> sinkWorkers,
                                         MetricsManager metrics,
                                         DeadLetterQueue dlq,
                                         long recordsRead) {
        if (!shutdownInitiated.compareAndSet(false, true)) {
            return; // Already running
        }

        logger.info("═══ GRACEFUL SHUTDOWN INITIATED ═══");

        // Step 1: Shut down reader executor
        shutdownExecutor(readerExecutor, "reader");

        // Step 2: Shut down dispatcher executor
        shutdownExecutor(dispatcherExecutor, "dispatcher");

        // Step 3: Shut down each sink worker (drains remaining queue items)
        for (Map.Entry<String, SinkWorker> entry : sinkWorkers.entrySet()) {
            logger.info("Shutting down sink worker: {}", entry.getKey());
            entry.getValue().shutdown();
        }

        // Step 4: Stop metrics reporter
        metrics.stopReporter();

        // Step 5: Print final validation report
        metrics.printFinalReport(dlq, recordsRead);

        // Step 6: Flush and close DLQ
        dlq.shutdown();

        logger.info("╔════════════════════════════════════════════════╗");
        logger.info("║   High-Throughput Fan-Out Engine — Stopped    ║");
        logger.info("╚════════════════════════════════════════════════╝");
    }

    /**
     * Shuts down an {@link ExecutorService} gracefully, waiting up to 30 seconds.
     *
     * @param executor the executor to shut down
     * @param name     descriptive name for logging
     */
    private static void shutdownExecutor(ExecutorService executor, String name) {
        executor.shutdown();
        try {
            if (!executor.awaitTermination(30, TimeUnit.SECONDS)) {
                logger.warn("{} executor did not terminate within 30 seconds — forcing", name);
                executor.shutdownNow();
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            executor.shutdownNow();
        }
    }
}
