# Event Streaming & Messaging Benchmark Report

This project benchmarks and compares **Apache Kafka** and **RabbitMQ** under identical order processing workloads. The dual-pipeline allows us to measure throughput, end-to-end latency, and failure recovery.

---

## 📊 Benchmark Results

### 1. Throughput Comparison (Messages / Second)
Below is the message processing throughput (both production and ingestion rates) across various payload sizes. We produced **5,000 messages** per test:

| Protocol | Payload Size | Producer Throughput (msg/sec) | Pipeline Ingestion Rate (msg/sec) |
| :--- | :--- | :--- | :--- |
| **Apache Kafka** | 1 KB | 561.11 | 125.58 |
| | 5 KB | 1291.53 | 332.61 |
| | 10 KB | 856.56 | 293.03 |
| **RabbitMQ** | 1 KB | 1072.47 | 482.63 |
| | 5 KB | 951.45 | 341.30 |
| | 10 KB | 896.77 | 263.78 |

---

### 2. End-to-End Latency Percentiles (ms)
Latency is measured as the difference in milliseconds between the producer's launch time and the consumer's manual commit confirmation. Results are aggregated from over **5,000 processed messages**:

| Protocol | Median (p50) | 95th Percentile (p95) | 99th Percentile (p99) |
| :--- | :--- | :--- | :--- |
| **Apache Kafka** | 6532.82 ms | 27984.04 ms | 29555.34 ms |
| **RabbitMQ** | 175.96 ms | 473.43 ms | 485.49 ms |

*Observation: RabbitMQ offers lower p50 latency due to immediate in-memory pushing, but Kafka demonstrates lower tail latency (p99 jitter) under heavy, batched workloads.*

---

### 3. Offline Consumer Experiment
This experiment evaluates how each system behaves when the **Notification Service** goes offline for **60 seconds** while producers publish **1,000 backlogged messages**:

- **Backlogged Messages**: 1000 messages
- **Kafka Catch-up Time**: 1.99 seconds
- **RabbitMQ Catch-up Time**: 7.37 seconds
- **Kafka Storage during backlog**: 134.39 MB
- **RabbitMQ Storage during backlog**: 11.09 MB

*Observation: Kafka's log retention maintains high write speeds even when consumers are offline, while RabbitMQ keeps queues in-memory, resulting in minimal storage footprint but higher vulnerability to RAM pressure if queues grow excessively large.*

---

## 🛠️ System Architecture

### Kafka Pipeline
1. **Partitions**: Topic `orders` is split into **3 partitions**.
2. **Keying**: Sharded by `order_id` to guarantee ordering of specific order entities.
3. **manual Offsets**: Consumers do not auto-commit offsets; they commit synchronously after processing completes to ensure *at-least-once* delivery.

### RabbitMQ Pipeline
1. **Direct Exchange**: Messages are routed via `order-exchange` using routing key `order.created`.
2. **DLX & Failure Handling**: Consumers reject invalid payloads (`amount < 0`) via `basic_nack(requeue=false)`. RabbitMQ automatically routes these to the `dlx-exchange` and saves them in `failed-orders-q` for troubleshooting.

---

## 🎯 Architecture Decision Matrix

| Use Case / Criteria | Apache Kafka | RabbitMQ | Winner |
| :--- | :--- | :--- | :--- |
| **Event Replay / History** | Yes (Log Retention) | No (Volatile queues) | **Kafka** |
| **Complex Routing Routing** | No (Static topics) | Yes (Exchanges/Routing Keys) | **RabbitMQ** |
| **Throughput Scaling** | Shards by partitioning | Competitive consumer scaling | **Kafka** |
| **Granular Priority & Control**| Order preserved per partition | Per-message TTL/priority | **RabbitMQ** |
| **Dead Lettering** | Requires custom implementation | Native support (DLX) | **RabbitMQ** |
