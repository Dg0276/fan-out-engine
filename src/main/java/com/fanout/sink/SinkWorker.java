package com.fanout.sink;

import com.fanout.metrics.MetricsManager;
import com.fanout.ratelimit.RateLimiterManager;
import com.fanout.retry.RetryHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Random;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Abstract base class for all sink workers in the fan-out engine.
 *
 * <p>Each sink worker operates on its own bounded {@link BlockingQueue} and uses
 * virtual threads for concurrent processing. Workers continuously poll their queue,
 * applying rate limiting before sending and using the retry handler for resilience.</p>
 *
 * <p>Subclasses must implement {@link #send(byte[], String)} to define the
 * sink-specific send behavior, and provide configuration for latency and failure rate.</p>
 */
public abstract class SinkWorker implements Runnable {

    private static final Logger logger = LoggerFactory.getLogger(SinkWorker.class);

    /** Random number generator for simulated latency and failures. */
    protected final Random random = new Random();

    private final String sinkType;
    private final BlockingQueue<byte[]> queue;
    private final RateLimiterManager rateLimiterManager;
    private final RetryHandler retryHandler;
    private final MetricsManager metricsManager;
    private final ExecutorService executor;
    private final AtomicBoolean running = new AtomicBoolean(true);

    /**
     * Constructs a new sink worker.
     *
     * @param sinkType           the sink type identifier (e.g., "rest", "grpc")
     * @param queueSize          bounded capacity for this sink's queue
     * @param rateLimiterManager rate limiter manager for throttling sends
     * @param retryHandler       retry handler for resilient send operations
     * @param metricsManager     metrics manager for recording success/failure
     */
    protected SinkWorker(String sinkType, int queueSize,
                         RateLimiterManager rateLimiterManager,
                         RetryHandler retryHandler,
                         MetricsManager metricsManager) {
        this.sinkType = sinkType;
        this.queue = new LinkedBlockingQueue<>(queueSize);
        this.rateLimiterManager = rateLimiterManager;
        this.retryHandler = retryHandler;
        this.metricsManager = metricsManager;
        this.executor = Executors.newVirtualThreadPerTaskExecutor();
    }

    /**
     * Enqueues a transformed payload for processing. Uses {@link BlockingQueue#put}
     * for backpressure — blocks if the queue is full.
     *
     * @param payload the serialized payload bytes
     * @throws InterruptedException if the current thread is interrupted while waiting
     */
    public void enqueue(byte[] payload) throws InterruptedException {
        // Backpressure: put() blocks when this sink's queue is at capacity
        queue.put(payload);
    }

    /**
     * Enqueues a poison pill (null sentinel) to signal this worker to shut down
     * after draining remaining items.
     */
    public void enqueuePoisonPill() {
        try {
            queue.put(new byte[0]); // Empty byte array as sentinel
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Main processing loop. Continuously takes items from the queue, applies
     * rate limiting, and sends via the retry handler.
     */
    @Override
    public void run() {
        Thread.currentThread().setName("sink-worker-" + sinkType);
        logger.info("[{}] Sink worker started — queue capacity: {}", sinkType, queue.remainingCapacity());

        while (running.get()) {
            try {
                byte[] payload = queue.take();

                // Poison pill detection — empty byte array signals shutdown
                if (payload.length == 0) {
                    logger.info("[{}] Poison pill received — draining remaining {} items",
                            sinkType, queue.size());
                    drainQueue();
                    break;
                }

                processPayload(payload);

            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                logger.warn("[{}] Sink worker interrupted", sinkType);
                break;
            }
        }

        logger.info("[{}] Sink worker stopped", sinkType);
    }

    /**
     * Processes a single payload: applies rate limiting, then sends with retry.
     *
     * @param payload the serialized bytes to send
     */
    private void processPayload(byte[] payload) {
        String recordId = extractRecordId(payload);

        // Rate limiting: blocks until a permit is available
        rateLimiterManager.acquire(sinkType);

        // Send with retry + DLQ escalation
        retryHandler.executeWithRetry(sinkType, recordId, payload, data -> {
            send(data, recordId);
            metricsManager.recordSuccess(sinkType);
        });
    }

    /**
     * Drains all remaining items from the queue and processes them.
     * Ensures zero data loss during shutdown.
     */
    private void drainQueue() {
        byte[] payload;
        while ((payload = queue.poll()) != null) {
            if (payload.length == 0) {
                continue; // Skip additional poison pills
            }
            processPayload(payload);
        }
    }

    /**
     * Sends the payload to the downstream sink. Subclasses implement this method
     * with sink-specific logic including simulated latency and failure.
     *
     * @param payload  the serialized bytes to send
     * @param recordId the record identifier for logging
     * @throws Exception if the send operation fails
     */
    protected abstract void send(byte[] payload, String recordId) throws Exception;

    /**
     * Simulates a random failure at the configured probability.
     *
     * @param failureRate probability of failure (0.0 to 1.0)
     * @throws RuntimeException if the simulated failure is triggered
     */
    protected void simulateFailure(double failureRate) {
        if (random.nextDouble() < failureRate) {
            throw new RuntimeException("Simulated " + sinkType + " failure");
        }
    }

    /**
     * Best-effort extraction of the record ID from the payload for logging.
     * Falls back to "unknown" if extraction fails.
     *
     * @param payload the serialized bytes
     * @return the extracted record ID or "unknown"
     */
    private String extractRecordId(byte[] payload) {
        try {
            // Try to find "id" in JSON-like payloads
            String snippet = new String(payload, 0, Math.min(payload.length, 200));
            int idxStart = snippet.indexOf("\"id\"");
            if (idxStart >= 0) {
                int colonIdx = snippet.indexOf(':', idxStart);
                int quoteStart = snippet.indexOf('"', colonIdx + 1);
                int quoteEnd = snippet.indexOf('"', quoteStart + 1);
                if (quoteStart >= 0 && quoteEnd > quoteStart) {
                    return snippet.substring(quoteStart + 1, quoteEnd);
                }
            }
            // For XML payloads
            int xmlStart = snippet.indexOf("<id>");
            int xmlEnd = snippet.indexOf("</id>");
            if (xmlStart >= 0 && xmlEnd > xmlStart) {
                return snippet.substring(xmlStart + 4, xmlEnd);
            }
        } catch (Exception ignored) {
            // Best-effort — fall through to default
        }
        return "unknown";
    }

    /**
     * Starts this sink worker in a virtual thread.
     */
    public void start() {
        executor.submit(this);
    }

    /**
     * Shuts down this sink worker's executor, waiting up to 60 seconds for
     * all tasks to complete.
     */
    public void shutdown() {
        running.set(false);
        executor.shutdown();
        try {
            if (!executor.awaitTermination(60, TimeUnit.SECONDS)) {
                logger.warn("[{}] Executor did not terminate within 60 seconds — forcing shutdown",
                        sinkType);
                executor.shutdownNow();
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            executor.shutdownNow();
        }
    }

    /** @return the sink type identifier */
    public String getSinkType() { return sinkType; }

    /** @return the underlying blocking queue */
    public BlockingQueue<byte[]> getQueue() { return queue; }
}
