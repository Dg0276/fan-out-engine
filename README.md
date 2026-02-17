# High-Throughput Fan-Out Engine

A production-quality **Java 21** application that reads large files (up to 100GB), transforms records, and fans them out concurrently to **4 downstream sinks** (REST, gRPC, MQ, Wide-Column DB) with rate limiting, backpressure, exponential-backoff retries, a Dead Letter Queue (DLQ), and live metrics.

---

## Table of Contents

- [Setup Instructions](#setup-instructions)
- [Architecture Diagram](#architecture-diagram)
- [Design Decisions](#design-decisions)
- [Assumptions](#assumptions)
- [Project Structure](#project-structure)
- [Configuration](#configuration)
- [Running Tests](#running-tests)
- [AI Prompts Used](#ai-prompts-used)

---

## Setup Instructions

### Prerequisites

| Tool       | Version | Required |
|------------|---------|----------|
| **Java**   | 21+     | ✅        |
| **Maven**  | 3.9+    | ✅        |

### Build

```bash
mvn clean package -q
```

This produces an uber-JAR at `target/fan-out-engine.jar` via the Maven Shade Plugin.

### Run

```bash
java --enable-preview -jar target/fan-out-engine.jar
```

### Expected Output

- Live metrics report every 5 seconds showing throughput, success/failure per sink
- DLQ entries written to `./dlq/failed_records.jsonl`
- Final **Zero Data Loss Validation** report at shutdown

### Run with Constrained Heap (Memory Management Proof)

```bash
java --enable-preview -Xmx512m -jar target/fan-out-engine.jar
```

The streaming ingestion layer ensures this works even with 100GB+ files.

---

## Architecture Diagram

```
┌──────────────────────────────────────────────────────────────────┐
│                    application.yaml (Config)                     │
└────────────────────────────┬─────────────────────────────────────┘
                             │
                             ▼
┌──────────────────────────────────────────────────────────────────┐
│                   ConfigLoader + AppConfig                       │
│              (SnakeYAML parsing + validation)                    │
└────────────────────────────┬─────────────────────────────────────┘
                             │
                             ▼
┌──────────────────────────────────────────────────────────────────┐
│              StreamingFileReader (Virtual Thread)                 │
│   Reads CSV/JSONL/Fixed-Width line-by-line (never full load)     │
│   Converts → CanonicalRecord → put() into mainQueue             │
│   Sends poison pill on EOF                                       │
└────────────────────────────┬─────────────────────────────────────┘
                             │ BlockingQueue<CanonicalRecord>
                             │ (capacity: 10,000 — BACKPRESSURE)
                             ▼
┌──────────────────────────────────────────────────────────────────┐
│            FanOutOrchestrator (Virtual Thread)                    │
│   take() from mainQueue → for each enabled sink:                 │
│     TransformerFactory.getStrategy(sink).transform(record)       │
│     SinkWorker.enqueue(transformedBytes)  ← blocks if full       │
│   Detects poison pill → propagates to all sink queues            │
└──────┬──────────┬──────────┬──────────┬──────────────────────────┘
       │          │          │          │
       ▼          ▼          ▼          ▼
   ┌───────┐ ┌────────┐ ┌───────┐ ┌─────────┐
   │ REST  │ │  gRPC  │ │  MQ   │ │ WideDB  │  ← Per-sink BlockingQueue
   │ Queue │ │  Queue │ │ Queue │ │  Queue  │     (bounded, BACKPRESSURE)
   │ 5000  │ │ 10000  │ │ 20000 │ │  50000  │
   └───┬───┘ └───┬────┘ └───┬───┘ └────┬────┘
       │         │          │          │
       ▼         ▼          ▼          ▼
   ┌───────┐ ┌────────┐ ┌───────┐ ┌─────────┐
   │REST   │ │gRPC    │ │MQ     │ │WideDB   │  ← SinkWorker (Virtual Thread)
   │Worker │ │Worker  │ │Worker │ │Worker   │
   │       │ │        │ │       │ │         │
   │50/sec │ │200/sec │ │500/sec│ │1000/sec │  ← Guava RateLimiter
   │5% fail│ │3% fail │ │2% fail│ │1% fail  │
   └───┬───┘ └───┬────┘ └───┬───┘ └────┬────┘
       │         │          │          │
       └─────────┴─────┬────┴──────────┘
                       ▼
              ┌─────────────────┐
              │  RetryHandler   │
              │ 3 attempts max  │
              │ Exponential     │
              │ backoff         │
              │ 100→300→900ms   │
              └────────┬────────┘
                       │ (all retries exhausted)
                       ▼
              ┌─────────────────┐       ┌──────────────────┐
              │ DeadLetterQueue │──────▶│ failed_records   │
              │ (file-backed)   │       │  .jsonl          │
              └─────────────────┘       └──────────────────┘
                       │
                       ▼
              ┌─────────────────┐
              │ MetricsManager  │  ← Reports every 5s
              │ AtomicLong      │  ← Thread-safe counters
              │ per-sink stats  │
              └─────────────────┘
```

### Data Transformation Flow

| Source Record | → | REST (JSON) | gRPC (Binary Frame) | MQ (XML) | WideDB (Avro) |
|---|---|---|---|---|---|
| `CanonicalRecord` | → | Jackson `ObjectMapper` | `[0x00][4B len][JSON]` | XML string builder | Apache Avro `GenericRecord` |

---

## Design Decisions

### 1. Backpressure Strategy — Bounded BlockingQueues with `put()`

We use **bounded `LinkedBlockingQueue`** at two levels:

- **`mainQueue` (10,000 capacity)**: Between the file reader and the dispatcher. When full, `put()` blocks the reader — the file is not read faster than the pipeline can process it.
- **Per-sink queues (configurable capacity)**: Between the dispatcher and each sink worker. When full, `put()` blocks the dispatcher — preventing any single slow sink from causing memory overflow.

This creates a **natural backpressure chain** without explicit sleep/poll loops or reactive frameworks. The JVM's thread scheduler handles all blocking efficiently with virtual threads.

**Why not Java Flow API / Reactive Streams?**
While `java.util.concurrent.Flow` provides a publisher/subscriber model, `BlockingQueue` with `put()` gives us identical backpressure semantics with far simpler code. Virtual threads eliminate the thread-scarcity concern that originally motivated reactive programming.

### 2. Concurrency Model — Java 21 Virtual Threads

We chose **Virtual Threads** (`Executors.newVirtualThreadPerTaskExecutor()`) because:

- **Massive concurrency**: Virtual threads are lightweight (~few KB stack), letting us run thousands of concurrent tasks without platform thread exhaustion.
- **Blocking is free**: Unlike platform threads where blocking wastes OS resources, virtual threads unmount from the carrier thread when blocked on I/O or `put()`, enabling efficient CPU utilization.
- **Simpler code**: No need for callback chains or reactive operators — straightforward blocking code that reads like sequential logic.

Each component runs in its own virtual thread: file reader, dispatcher, and each sink worker.

### 3. Rate Limiting — Guava Token Bucket

Guava's `RateLimiter` provides a smooth token-bucket algorithm. Each sink gets its own `RateLimiter` initialized from `application.yaml`. The `acquire()` call blocks the virtual thread until a permit is available — integrating naturally with the backpressure chain.

### 4. Resilience — Exponential Backoff + DLQ

Failed sends are retried with exponential backoff (100ms → 300ms → 900ms). After 3 attempts, the record is written to a file-based DLQ (`./dlq/failed_records.jsonl`). This ensures **zero data loss**: every record is either successfully sent or persisted in the DLQ.

### 5. Design Patterns

| Pattern | Where Used |
|---------|-----------|
| **Strategy** | `TransformationStrategy` interface + 4 format-specific implementations |
| **Factory** | `TransformerFactory` (strategy registry), `SinkFactory` (sink worker creation) |
| **Template Method** | `SinkWorker` abstract class with `send()` hook for concrete workers |
| **Poison Pill** | `CanonicalRecord.poisonPill()` sentinel for graceful shutdown propagation |

---

## Assumptions

1. **File formats**: CSV files have a header row (`id,timestamp,payload`). Payload in CSV uses `key=value;key=value` format.
2. **Network simulation**: All sinks are mock implementations with configurable latency and failure rates. No actual network calls are made.
3. **Single-node execution**: The application runs on a single JVM. Horizontal scaling (multiple nodes reading partitions) is out of scope.
4. **Character encoding**: All input files are UTF-8 encoded.
5. **Shutdown**: The application terminates when all records are processed. Ctrl+C triggers graceful shutdown via JVM shutdown hook.
6. **DLQ format**: Failed records are stored as JSONL (one JSON object per line) for easy parsing and reprocessing.
7. **Rate limits**: Configured per second. The Guava `RateLimiter` smooths bursts automatically.

---

## Project Structure

```
fan-out-engine/
├── pom.xml                          # Maven build (Java 21, Shade plugin)
├── application.yaml                 # External configuration
├── data/
│   └── sample_records.csv           # 25-row test dataset
├── docs/
│   └── architecture.md              # Detailed architecture notes
├── src/main/java/com/fanout/
│   ├── Main.java                    # Entry point, shutdown orchestration
│   ├── config/
│   │   ├── AppConfig.java           # Configuration POJO
│   │   └── ConfigLoader.java        # YAML loading + validation
│   ├── model/
│   │   └── CanonicalRecord.java     # Canonical data model + poison pill
│   ├── ingestion/
│   │   └── StreamingFileReader.java # Line-by-line file reader
│   ├── transformation/
│   │   ├── TransformationStrategy.java  # Strategy interface
│   │   ├── RestTransformer.java     # → JSON (Jackson)
│   │   ├── GrpcTransformer.java     # → Binary frame
│   │   ├── MqTransformer.java       # → XML
│   │   └── WideDbTransformer.java   # → Avro
│   ├── factory/
│   │   ├── TransformerFactory.java  # Strategy registry
│   │   └── SinkFactory.java         # Sink worker factory
│   ├── sink/
│   │   ├── SinkWorker.java          # Abstract base (template method)
│   │   ├── RestSinkWorker.java      # HTTP/2 POST simulation
│   │   ├── GrpcSinkWorker.java      # gRPC streaming simulation
│   │   ├── MqSinkWorker.java        # MQ publish simulation
│   │   └── WideDbSinkWorker.java    # DB upsert simulation
│   ├── ratelimit/
│   │   └── RateLimiterManager.java  # Per-sink Guava RateLimiters
│   ├── retry/
│   │   └── RetryHandler.java        # Exponential backoff + DLQ
│   ├── dlq/
│   │   └── DeadLetterQueue.java     # File-based DLQ (JSONL)
│   ├── metrics/
│   │   └── MetricsManager.java      # AtomicLong counters + reporter
│   └── orchestrator/
│       └── FanOutOrchestrator.java  # Core fan-out dispatcher
├── src/main/resources/
│   ├── logback.xml                  # Logging configuration
│   └── record.avsc                  # Avro schema
└── src/test/java/com/fanout/
    ├── transformation/
    │   ├── RestTransformerTest.java
    │   ├── GrpcTransformerTest.java
    │   ├── MqTransformerTest.java
    │   ├── WideDbTransformerTest.java
    │   └── TransformerFactoryTest.java
    └── orchestrator/
        └── FanOutOrchestratorIntegrationTest.java
```

---

## Configuration

All settings are in `application.yaml`:

```yaml
input:
  filePath: "data/sample_records.csv"
  format: "CSV"       # CSV | JSONL | FIXED_WIDTH

sinks:
  rest:
    enabled: true
    rateLimit: 50      # requests/sec
    queueSize: 5000
  grpc:
    enabled: true
    rateLimit: 200
    queueSize: 10000
  mq:
    enabled: true
    rateLimit: 500
    queueSize: 20000
  wideDb:
    enabled: true
    rateLimit: 1000
    queueSize: 50000

retry:
  maxAttempts: 3
  initialDelayMs: 100
  backoffMultiplier: 3

metrics:
  reportIntervalSeconds: 5
```

---

## Running Tests

```bash
# Run all tests
mvn test

# Run only transformer unit tests
mvn test -Dtest="com.fanout.transformation.*"

# Run only integration tests
mvn test -Dtest="com.fanout.orchestrator.*"
```

---

## AI Prompts Used

### Prompt 1 — Full System Design & Implementation

> "You are a senior Java engineer. Build a complete, production-quality, runnable Java 21 application called the High-Throughput Fan-Out Engine. This system reads large files (up to 100GB), transforms records, and fans out data concurrently to 4 downstream sinks (REST, gRPC, MQ, Wide-Column DB) with rate limiting, backpressure, retries, a Dead Letter Queue, and live metrics. Implement every component in one complete Maven project with Java 21 Virtual Threads, Jackson, Guava RateLimiter, Apache Avro, JAXB, SLF4J+Logback, SnakeYAML. No Spring Boot."

This single prompt was used to generate the complete project structure, all 27 source files, and the Maven build configuration.

### Prompt 2 — Verification & Gap Analysis

> "Check all requirements from the Java Backend Engineering Challenge rubric against the implementation. Identify what's done and what's missing."

Used to audit the project against the challenge evaluation criteria, revealing the need for unit tests, integration tests, README.md, and /docs.

### Prompt 3 — Submission Artifacts

> "Complete the missing parts: unit tests for transformers, integration tests for the orchestrator using Mockito, README.md with architecture diagram, design decisions, and assumptions. Push to GitHub."

Used to generate all remaining submission artifacts.

---

## License

This project was built as an engineering challenge submission. All rights reserved.
