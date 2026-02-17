# Architecture: High-Throughput Fan-Out Engine

## System Overview

The Fan-Out Engine is a data pipeline that ingests records from flat files, transforms them into sink-specific formats, and dispatches them concurrently to 4 downstream sinks with full resilience guarantees.

## Component Architecture

### Layer 1 — Ingestion (Producer)

**`StreamingFileReader`** reads the input file line-by-line using `BufferedReader`, ensuring constant memory usage regardless of file size. Each line is parsed into a `CanonicalRecord` (the universal internal format) and pushed into the `mainQueue` via `put()`, which blocks when the queue is full — providing backpressure.

Supported formats: CSV, JSONL, Fixed-Width.

### Layer 2 — Transformation (Strategy Pattern)

**`TransformerFactory`** maintains a registry of `TransformationStrategy` implementations:

| Strategy | Output | Library |
|----------|--------|---------|
| `RestTransformer` | JSON | Jackson |
| `GrpcTransformer` | Binary frame (`[0x00][4B len][JSON]`) | Manual ByteBuffer |
| `MqTransformer` | XML | Manual string builder with escaping |
| `WideDbTransformer` | Avro binary | Apache Avro GenericRecord |

Adding a new sink format requires only implementing `TransformationStrategy` and registering it in the factory — zero changes to the orchestrator.

### Layer 3 — Distribution (Fan-Out)

**`FanOutOrchestrator`** takes records from `mainQueue`, transforms each to all enabled sink formats, and enqueues the transformed bytes into per-sink `BlockingQueue`s. Each `SinkWorker` (running in its own virtual thread) polls its queue, applies rate limiting, and sends via the `RetryHandler`.

### Layer 4 — Resilience

- **Rate Limiting**: Guava `RateLimiter` (token bucket) per sink
- **Retry**: Exponential backoff (100ms → 300ms → 900ms), max 3 attempts
- **DLQ**: File-based JSONL for records that exhaust all retries
- **Backpressure**: Bounded `LinkedBlockingQueue` at every stage

## Data Flow

```
File → StreamingFileReader → mainQueue(10K) → FanOutOrchestrator
                                                  │
                              ┌───────────────────┼───────────────────┐
                              │                   │                   │
                              ▼                   ▼                   ▼
                         SinkQueue(N)        SinkQueue(N)        SinkQueue(N)
                              │                   │                   │
                         RateLimiter         RateLimiter         RateLimiter
                              │                   │                   │
                         RetryHandler        RetryHandler        RetryHandler
                              │                   │                   │
                           Success              Success            Success
                              or                  or                 or
                           → DLQ               → DLQ              → DLQ
```

## Concurrency Model

All concurrency uses **Java 21 Virtual Threads**:

- 1 virtual thread: File reader
- 1 virtual thread: Fan-out dispatcher
- N virtual threads: Sink workers (one per enabled sink)
- 1 virtual thread: Metrics reporter

Virtual threads are lightweight (~few KB) and unmount from carrier threads when blocked, making blocking operations (queue `put()`/`take()`, `RateLimiter.acquire()`, `Thread.sleep()` for retry backoff) highly efficient.

## Shutdown Protocol

1. File reader finishes → sends poison pill to `mainQueue`
2. Orchestrator detects poison pill → sends poison pill to each sink queue → exits
3. Each sink worker detects poison pill → drains remaining items → exits
4. Metrics reporter stops
5. Final validation report printed (success + DLQ = total read)
6. DLQ file flushed and closed

This guarantees **zero data loss**: every record is accounted for.
