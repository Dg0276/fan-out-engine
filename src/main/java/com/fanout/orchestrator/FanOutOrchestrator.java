package com.fanout.orchestrator;

import com.fanout.config.AppConfig;
import com.fanout.factory.TransformerFactory;
import com.fanout.model.CanonicalRecord;
import com.fanout.sink.SinkWorker;
import com.fanout.transformation.TransformationStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;

/**
 * Core fan-out dispatcher that reads {@link CanonicalRecord} instances from the
 * main queue and distributes transformed payloads to all enabled sink queues.
 *
 * <p><b>Backpressure Flow:</b></p>
 * <pre>
 * File Reader → blocks when mainQueue full (via put())
 *    ↓ (mainQueue — capacity: 10,000)
 * Dispatcher → blocks when any sink queue full (via SinkWorker.enqueue() → put())
 *    ↓ (per-sink queues — capacity from config)
 * Sink Worker → rate-limited by Guava RateLimiter (token bucket)
 * </pre>
 *
 * <p>The dispatcher runs in a single virtual thread. When it detects a poison-pill
 * record, it propagates a poison pill to each sink queue and terminates.</p>
 */
public class FanOutOrchestrator implements Runnable {

    private static final Logger logger = LoggerFactory.getLogger(FanOutOrchestrator.class);

    private final BlockingQueue<CanonicalRecord> mainQueue;
    private final TransformerFactory transformerFactory;
    private final Map<String, SinkWorker> sinkWorkers;
    private final AppConfig config;
    private final CountDownLatch completionLatch = new CountDownLatch(1);

    /**
     * Constructs the fan-out orchestrator.
     *
     * @param mainQueue          the main inbound record queue (backpressure source)
     * @param transformerFactory factory for obtaining per-sink transformers
     * @param sinkWorkers        map of enabled sink workers
     * @param config             application configuration
     */
    public FanOutOrchestrator(BlockingQueue<CanonicalRecord> mainQueue,
                              TransformerFactory transformerFactory,
                              Map<String, SinkWorker> sinkWorkers,
                              AppConfig config) {
        this.mainQueue = mainQueue;
        this.transformerFactory = transformerFactory;
        this.sinkWorkers = sinkWorkers;
        this.config = config;
    }

    /**
     * Main dispatch loop. Takes records from the main queue and fans out
     * transformed payloads to each enabled sink's queue.
     *
     * <p>This method blocks on {@link BlockingQueue#take()} when the main queue
     * is empty, and blocks on {@link SinkWorker#enqueue(byte[])} when a sink
     * queue is full — creating a complete backpressure chain from file reader
     * to sink workers.</p>
     */
    @Override
    public void run() {
        Thread.currentThread().setName("fan-out-dispatcher");
        logger.info("Fan-out dispatcher started — dispatching to {} sinks: {}",
                sinkWorkers.size(), sinkWorkers.keySet());

        long dispatchedCount = 0;

        try {
            while (true) {
                // Take from main queue — blocks when empty (backpressure from reader)
                CanonicalRecord record = mainQueue.take();

                // Poison pill detection — propagate shutdown to all sinks
                if (record.isPoisonPill()) {
                    logger.info("Poison pill received — propagating shutdown to {} sinks (dispatched: {})",
                            sinkWorkers.size(), dispatchedCount);
                    propagatePoisonPill();
                    break;
                }

                // Fan out: transform and enqueue to each enabled sink
                for (Map.Entry<String, SinkWorker> entry : sinkWorkers.entrySet()) {
                    String sinkType = entry.getKey();
                    SinkWorker worker = entry.getValue();

                    try {
                        // Phase 4: Transform record to sink-specific format
                        TransformationStrategy strategy = transformerFactory.getStrategy(sinkType);
                        byte[] transformed = strategy.transform(record);

                        // Phase 7: Enqueue with backpressure — blocks when sink queue is full
                        worker.enqueue(transformed);

                    } catch (Exception transformException) {
                        logger.error("Failed to transform/enqueue record {} for sink {}: {}",
                                record.getId(), sinkType, transformException.getMessage());
                    }
                }

                dispatchedCount++;
                if (dispatchedCount % 1000 == 0) {
                    logger.info("Dispatched {} records to {} sinks", dispatchedCount, sinkWorkers.size());
                }
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            logger.warn("Fan-out dispatcher interrupted — propagating shutdown");
            propagatePoisonPill();
        } finally {
            completionLatch.countDown();
            logger.info("Fan-out dispatcher terminated — total dispatched: {}", dispatchedCount);
        }
    }

    /**
     * Sends a poison pill to each sink worker's queue to trigger graceful shutdown.
     */
    private void propagatePoisonPill() {
        for (Map.Entry<String, SinkWorker> entry : sinkWorkers.entrySet()) {
            entry.getValue().enqueuePoisonPill();
            logger.debug("Poison pill sent to sink: {}", entry.getKey());
        }
    }

    /**
     * Blocks the calling thread until the dispatcher has finished processing
     * (either by receiving a poison pill or being interrupted).
     *
     * @throws InterruptedException if the waiting thread is interrupted
     */
    public void awaitCompletion() throws InterruptedException {
        completionLatch.await();
    }
}
