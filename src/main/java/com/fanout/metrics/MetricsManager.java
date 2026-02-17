package com.fanout.metrics;

import com.fanout.dlq.DeadLetterQueue;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.text.NumberFormat;
import java.time.Instant;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Thread-safe metrics manager that tracks processing statistics using {@link AtomicLong}
 * counters and publishes periodic reports via a background virtual thread.
 *
 * <p>Tracks global counters (total processed, success, failures, retries) as well as
 * per-sink breakdowns. A background reporter thread prints formatted metrics at a
 * configurable interval.</p>
 */
public class MetricsManager {

    private static final Logger logger = LoggerFactory.getLogger(MetricsManager.class);
    private static final NumberFormat NUMBER_FORMAT = NumberFormat.getInstance(Locale.US);

    // ── Global counters ──
    private final AtomicLong totalProcessed = new AtomicLong(0);
    private final AtomicLong totalSuccess = new AtomicLong(0);
    private final AtomicLong totalFailures = new AtomicLong(0);
    private final AtomicLong totalRetries = new AtomicLong(0);

    // ── Per-sink counters ──
    private final Map<String, AtomicLong> successPerSink = new ConcurrentHashMap<>();
    private final Map<String, AtomicLong> failurePerSink = new ConcurrentHashMap<>();

    // ── Throughput tracking ──
    private final long startTimeMs = System.currentTimeMillis();

    // ── Reporter control ──
    private final AtomicBoolean reporterRunning = new AtomicBoolean(false);
    private Thread reporterThread;

    /**
     * Records a successful send operation for the specified sink.
     *
     * @param sinkType the sink type identifier
     */
    public void recordSuccess(String sinkType) {
        totalProcessed.incrementAndGet();
        totalSuccess.incrementAndGet();
        successPerSink.computeIfAbsent(sinkType, key -> new AtomicLong(0)).incrementAndGet();
    }

    /**
     * Records a permanent failure (all retries exhausted) for the specified sink.
     *
     * @param sinkType the sink type identifier
     */
    public void recordFailure(String sinkType) {
        totalProcessed.incrementAndGet();
        totalFailures.incrementAndGet();
        failurePerSink.computeIfAbsent(sinkType, key -> new AtomicLong(0)).incrementAndGet();
    }

    /**
     * Records a retry attempt for the specified sink.
     *
     * @param sinkType the sink type identifier
     */
    public void recordRetry(String sinkType) {
        totalRetries.incrementAndGet();
    }

    /**
     * Starts the background metrics reporter thread that prints formatted
     * reports at the configured interval.
     *
     * @param dlq the Dead Letter Queue for reading current DLQ entry count
     */
    public void startReporter(DeadLetterQueue dlq) {
        startReporter(5, dlq);
    }

    /**
     * Starts the background metrics reporter thread with a custom interval.
     *
     * @param intervalSeconds interval between reports in seconds
     * @param dlq             the Dead Letter Queue for reading current DLQ entry count
     */
    public void startReporter(int intervalSeconds, DeadLetterQueue dlq) {
        if (reporterRunning.compareAndSet(false, true)) {
            reporterThread = Thread.ofVirtual().name("metrics-reporter").start(() -> {
                logger.info("Metrics reporter started — reporting every {} seconds", intervalSeconds);
                while (reporterRunning.get()) {
                    try {
                        Thread.sleep(intervalSeconds * 1000L);
                        if (reporterRunning.get()) {
                            printReport(dlq);
                        }
                    } catch (InterruptedException exception) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
            });
        }
    }

    /**
     * Stops the background metrics reporter thread.
     */
    public void stopReporter() {
        reporterRunning.set(false);
        if (reporterThread != null) {
            reporterThread.interrupt();
        }
    }

    /**
     * Prints a formatted live metrics report to the logger.
     *
     * @param dlq the Dead Letter Queue for reading current DLQ entry count
     */
    private void printReport(DeadLetterQueue dlq) {
        long elapsedSeconds = Math.max(1, (System.currentTimeMillis() - startTimeMs) / 1000);
        long processed = totalProcessed.get();
        long throughput = processed / elapsedSeconds;

        String report = String.format("""
                
                ════════════════════════════════════════════════
                  📊 METRICS REPORT @ %s
                ════════════════════════════════════════════════
                  Total Processed : %s
                  Throughput      : %s rec/sec
                  Total Success   : %s
                  Total Failures  : %s
                  Total Retries   : %s
                  DLQ Entries     : %s
                ────────────────────────────────────────────────
                  SINK BREAKDOWN:
                  REST   → Success: %-8s | Failures: %s
                  gRPC   → Success: %-8s | Failures: %s
                  MQ     → Success: %-8s | Failures: %s
                  WideDB → Success: %-8s | Failures: %s
                ════════════════════════════════════════════════""",
                Instant.now(),
                NUMBER_FORMAT.format(processed),
                NUMBER_FORMAT.format(throughput),
                NUMBER_FORMAT.format(totalSuccess.get()),
                NUMBER_FORMAT.format(totalFailures.get()),
                NUMBER_FORMAT.format(totalRetries.get()),
                NUMBER_FORMAT.format(dlq.getFailedCount()),
                NUMBER_FORMAT.format(getSinkSuccess("rest")),
                NUMBER_FORMAT.format(getSinkFailure("rest")),
                NUMBER_FORMAT.format(getSinkSuccess("grpc")),
                NUMBER_FORMAT.format(getSinkFailure("grpc")),
                NUMBER_FORMAT.format(getSinkSuccess("mq")),
                NUMBER_FORMAT.format(getSinkFailure("mq")),
                NUMBER_FORMAT.format(getSinkSuccess("wideDb")),
                NUMBER_FORMAT.format(getSinkFailure("wideDb"))
        );

        logger.info(report);
    }

    /**
     * Prints a final summary report — called once during graceful shutdown.
     *
     * @param dlq          the Dead Letter Queue
     * @param recordsRead  total records read from the input file
     */
    public void printFinalReport(DeadLetterQueue dlq, long recordsRead) {
        long successCount = totalSuccess.get();
        long failureCount = totalFailures.get();
        long totalAccounted = successCount + failureCount;
        // Each record fans out to 4 sinks, so we compare per-sink totals
        // For zero-data-loss: every record must be accounted across all sinks
        boolean passed = totalAccounted == (recordsRead * getEnabledSinkCount(dlq));

        String validationStatus = passed
                ? "✅ PASSED (no data loss)"
                : "⚠️ MISMATCH (expected " + (recordsRead * getEnabledSinkCount(dlq))
                  + ", got " + totalAccounted + ")";

        String report = String.format("""
                
                ════════════════════════════════════════════════
                  ✅ ZERO DATA LOSS VALIDATION
                ════════════════════════════════════════════════
                  Records Read        : %s
                  Records Successful  : %s
                  Records in DLQ      : %s
                  TOTAL ACCOUNTED     : %s  ← must equal Records Read × Sinks
                  VALIDATION STATUS   : %s
                ════════════════════════════════════════════════""",
                NUMBER_FORMAT.format(recordsRead),
                NUMBER_FORMAT.format(successCount),
                NUMBER_FORMAT.format(dlq.getFailedCount()),
                NUMBER_FORMAT.format(totalAccounted),
                validationStatus
        );

        logger.info(report);
    }

    /** @return total processed across all sinks */
    public long getTotalProcessed() { return totalProcessed.get(); }
    /** @return total successful sends */
    public long getTotalSuccess() { return totalSuccess.get(); }
    /** @return total permanent failures */
    public long getTotalFailures() { return totalFailures.get(); }

    private long getSinkSuccess(String sinkType) {
        AtomicLong counter = successPerSink.get(sinkType);
        return counter != null ? counter.get() : 0;
    }

    private long getSinkFailure(String sinkType) {
        AtomicLong counter = failurePerSink.get(sinkType);
        return counter != null ? counter.get() : 0;
    }

    private int getEnabledSinkCount(DeadLetterQueue dlq) {
        // Count sinks that have any recorded activity
        int count = 0;
        for (String sink : new String[]{"rest", "grpc", "mq", "wideDb"}) {
            if (successPerSink.containsKey(sink) || failurePerSink.containsKey(sink)) {
                count++;
            }
        }
        return Math.max(count, 1);
    }
}
