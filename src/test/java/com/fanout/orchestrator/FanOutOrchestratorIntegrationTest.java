package com.fanout.orchestrator;

import com.fanout.config.AppConfig;
import com.fanout.factory.TransformerFactory;
import com.fanout.model.CanonicalRecord;
import com.fanout.sink.SinkWorker;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.*;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/**
 * Integration tests for {@link FanOutOrchestrator} — validates the core dispatch
 * logic including fan-out to multiple sinks, poison-pill propagation, and
 * backpressure behavior.
 *
 * <p>Uses Mockito to mock {@link SinkWorker} instances while exercising the
 * real {@link TransformerFactory} and {@link FanOutOrchestrator} logic.</p>
 */
@ExtendWith(MockitoExtension.class)
class FanOutOrchestratorIntegrationTest {

    @Mock
    private AppConfig config;

    private TransformerFactory transformerFactory;
    private BlockingQueue<CanonicalRecord> mainQueue;

    @BeforeEach
    void setUp() {
        transformerFactory = new TransformerFactory();
        mainQueue = new LinkedBlockingQueue<>(100);
    }

    @Test
    @DisplayName("Orchestrator fans out each record to all enabled sinks")
    void testFanOutToAllSinks() throws Exception {
        // Create mock sink workers
        Map<String, SinkWorker> mockSinks = createMockSinks("rest", "grpc", "mq", "wideDb");

        FanOutOrchestrator orchestrator = new FanOutOrchestrator(
                mainQueue, transformerFactory, mockSinks, config);

        // Enqueue a record then a poison pill
        CanonicalRecord record = createTestRecord("REC001");
        mainQueue.put(record);
        mainQueue.put(CanonicalRecord.poisonPill());

        // Run orchestrator in a virtual thread
        ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
        executor.submit(orchestrator);
        orchestrator.awaitCompletion();
        executor.shutdown();
        executor.awaitTermination(10, TimeUnit.SECONDS);

        // Verify each sink received exactly one enqueue call + one poison pill
        for (SinkWorker mock : mockSinks.values()) {
            verify(mock, times(1)).enqueue(any(byte[].class));
            verify(mock, times(1)).enqueuePoisonPill();
        }
    }

    @Test
    @DisplayName("Orchestrator correctly propagates poison pill to all sinks")
    void testPoisonPillPropagation() throws Exception {
        Map<String, SinkWorker> mockSinks = createMockSinks("rest", "grpc");

        FanOutOrchestrator orchestrator = new FanOutOrchestrator(
                mainQueue, transformerFactory, mockSinks, config);

        // Only a poison pill — no records
        mainQueue.put(CanonicalRecord.poisonPill());

        ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
        executor.submit(orchestrator);
        orchestrator.awaitCompletion();
        executor.shutdown();
        executor.awaitTermination(10, TimeUnit.SECONDS);

        // Each sink should receive poison pill but no data enqueue
        for (SinkWorker mock : mockSinks.values()) {
            verify(mock, never()).enqueue(any(byte[].class));
            verify(mock, times(1)).enqueuePoisonPill();
        }
    }

    @Test
    @DisplayName("Orchestrator handles multiple records before poison pill")
    void testMultipleRecords() throws Exception {
        Map<String, SinkWorker> mockSinks = createMockSinks("rest", "grpc", "mq", "wideDb");

        FanOutOrchestrator orchestrator = new FanOutOrchestrator(
                mainQueue, transformerFactory, mockSinks, config);

        // Enqueue 5 records + poison pill
        for (int i = 1; i <= 5; i++) {
            mainQueue.put(createTestRecord("REC" + String.format("%03d", i)));
        }
        mainQueue.put(CanonicalRecord.poisonPill());

        ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
        executor.submit(orchestrator);
        orchestrator.awaitCompletion();
        executor.shutdown();
        executor.awaitTermination(10, TimeUnit.SECONDS);

        // Each sink should receive exactly 5 enqueue calls
        for (SinkWorker mock : mockSinks.values()) {
            verify(mock, times(5)).enqueue(any(byte[].class));
            verify(mock, times(1)).enqueuePoisonPill();
        }
    }

    @Test
    @DisplayName("Orchestrator signals completion via awaitCompletion latch")
    void testCompletionSignal() throws Exception {
        Map<String, SinkWorker> mockSinks = createMockSinks("rest");

        FanOutOrchestrator orchestrator = new FanOutOrchestrator(
                mainQueue, transformerFactory, mockSinks, config);

        mainQueue.put(CanonicalRecord.poisonPill());

        ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
        executor.submit(orchestrator);

        // awaitCompletion should return within a reasonable time
        boolean completed = completedWithinTimeout(orchestrator, 5, TimeUnit.SECONDS);
        assertTrue(completed, "Orchestrator must signal completion after processing poison pill");

        executor.shutdown();
    }

    @Test
    @DisplayName("Orchestrator handles transformation errors gracefully")
    void testTransformationErrorHandling() throws Exception {
        Map<String, SinkWorker> mockSinks = createMockSinks("rest");

        FanOutOrchestrator orchestrator = new FanOutOrchestrator(
                mainQueue, transformerFactory, mockSinks, config);

        // Create a record with null payload which some transformers may handle differently
        CanonicalRecord record = new CanonicalRecord("REC_ERR", "2024-01-15T10:00:00Z", null);
        mainQueue.put(record);
        mainQueue.put(CanonicalRecord.poisonPill());

        ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
        executor.submit(orchestrator);
        orchestrator.awaitCompletion();
        executor.shutdown();
        executor.awaitTermination(10, TimeUnit.SECONDS);

        // Should still propagate poison pill even if transform fails
        verify(mockSinks.get("rest"), times(1)).enqueuePoisonPill();
    }

    // ─── Helpers ────────────────────────────────────

    private Map<String, SinkWorker> createMockSinks(String... sinkTypes) {
        Map<String, SinkWorker> sinks = new LinkedHashMap<>();
        for (String type : sinkTypes) {
            SinkWorker mock = mock(SinkWorker.class);
            sinks.put(type, mock);
        }
        return sinks;
    }

    private CanonicalRecord createTestRecord(String id) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("name", "TestUser");
        payload.put("age", "25");
        return new CanonicalRecord(id, "2024-01-15T10:00:00Z", payload);
    }

    private boolean completedWithinTimeout(FanOutOrchestrator orchestrator,
                                           long timeout, TimeUnit unit
    ) throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        Thread.ofVirtual().start(() -> {
            try {
                orchestrator.awaitCompletion();
                latch.countDown();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        return latch.await(timeout, unit);
    }
}
