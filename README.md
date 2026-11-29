# nestjs-apache-pulsar

> A high-throughput, event-driven messaging integration and microservice architecture built with NestJS 11 and Apache Pulsar, implementing custom client lifecycle management, producer connection pooling, and continuous non-blocking consumer streams.

**Inception (First Commit):** `2025-02-26` • **Batch / Horizon:** `Batch 2024–2025` • **Architecture Domain:** `Cloud Native Pub/Sub / Event Streaming`

---

## 📌 Architecture & Overview

`nestjs-apache-pulsar` demonstrates a native enterprise integration between the NestJS v11 application framework and **Apache Pulsar 4.0.0**, an advanced distributed pub/sub messaging and streaming platform. Rather than relying on generic third-party abstraction layers, the project constructs a dedicated NestJS dynamic provider and abstract template layer directly on top of the official C++ client Node.js binding (`pulsar-client` v1.12.0).

* **Context:** Architectural proof-of-concept and technical reference implementation establishing production patterns for high-throughput messaging, segregated storage (Apache BookKeeper), metadata coordination (ZooKeeper), and asynchronous queue consumption in NestJS microservice ecosystems.
* **Key Patterns:**
  * **Driver Encapsulation & Factory Provider:** Direct instantiation of the native `pulsar-client` client via an asynchronous NestJS factory provider (`PULSAR_CLIENT`), reading cluster connection parameters dynamically from `@nestjs/config`.
  * **Producer Connection Pooling & Topic Caching:** `PulsarProducerService` maintains an internal hash map (`Map<string, Producer>`) caching instantiated topic producers, eliminating expensive producer connection handshakes on recurrent message dispatch.
  * **Template Method Consumer Pattern:** Abstract base consumer (`PulsarConsumer<T>`) implementing `OnModuleInit`, providing standardized lifecycle hook orchestration, subscription handling, payload deserialization (`Buffer` to JSON), error recovery, and explicit message acknowledgement.
  * **Multi-Tiered Infrastructure Topology:** Containerized orchestration separating coordination (ZooKeeper), ledger log storage (Apache BookKeeper bookies), and stateless query/routing brokers (Pulsar Broker).

### Infrastructure & Messaging Architecture

```
                                  +---------------------------------------+
                                  |         ZooKeeper (Port 2181)         |
                                  |     Metadata Store & Coordination     |
                                  +-------------------+-------------------+
                                                      |
                                                      v
+--------------------------+      +-------------------+-------------------+
|  BookKeeper (Bookie)     | <--- |      Apache Pulsar Broker             |
|  Ledger / Log Storage    |      |      Port 6650: Pulsar Binary Protocol|
|  (Data Dir: ./data/book) |      |      Port 8080: Web Admin Service     |
+--------------------------+      +-------------------+-------------------+
                                                      ^
                                                      | TCP (pulsar://localhost:6650)
                                                      |
                   +----------------------------------+----------------------------------+
                   |                                                                     |
                   v                                                                     v
       [ PulsarProducerService ]                                                [ AppConsumer ]
                   ^                                                                     |
                   | Ingress Dispatch                                                    v
         [ AppController ]                                                     [ PulsarConsumer<T> ]
                   ^                                                          (Abstract Lifecycle Loop)
                   | HTTP POST /                                                         |
            (HTTP Client)                                                                v
                                                                                Log & Acknowledge
```

---

## 🛠 Tech Stack

* **Runtime & Framework:** Node.js `>= 22` / TypeScript `5.7`, NestJS `11.0.10`, Express `5.0.0`
* **Messaging & Transport:** Apache Pulsar `4.0.0`, Apache BookKeeper, Apache ZooKeeper, `pulsar-client` `1.12.0`
* **Configuration:** `@nestjs/config` `4.0.0`
* **Compiler & Tooling:** SWC (`@swc/cli` `0.6.0`, `@swc/core` `1.11.1`), Prettier `3.5`, ESLint `9.21`, pnpm
* **Testing:** Jest `29.7.0`, ts-jest `29.2.6`, Supertest `7.0.0`
* **Infrastructure Orchestration:** Docker & Docker Compose v3

---

## ✨ Features & Endpoints

* **Custom Pulsar Module Abstraction:** Decoupled `PulsarModule` exporting reusable client instances and producer singletons throughout the NestJS IoC container.
* **Connection Reusability & Producer Caching:** Automated producer instantiation and caching per topic to maximize throughput and minimize network socket overhead.
* **Type-Safe Consumer Pipeline:** Generic abstract consumer (`PulsarConsumer<T>`) handling binary buffer decoding, JSON deserialization, exception catching, and topic acknowledgement.
* **Mass Ingestion Benchmarking:** HTTP entry point capable of firing sequential batches (1,000 messages per request) to evaluate producer throughput and broker ingestion latencies.

### Key API Routes & Messaging Topics

| Method / Protocol | Route / Event / Topic | Description |
|---|---|---|
| `POST` | `/` | Ingress endpoint receiving arbitrary JSON payload and publishing a batch of 1,000 messages to Pulsar. |
| `TOPIC` | `persistent://public/default/test` | Standard persistent Pulsar topic scoped under tenant `public` and namespace `default`. |
| `SUBSCRIPTION` | `nestjs` | Shared durable subscription group consuming messages from `TEST_TOPIC`. |

---

## 🚀 Getting Started

### Prerequisites

* **Node.js:** `>= 20.x` or `>= 22.x` (LTS recommended)
* **Package Manager:** `pnpm` (configured with `onlyBuiltDependencies` for native C++ bindings)
* **Docker & Docker Compose:** Docker Desktop or Docker Engine `>= 24.0`
* **Build Essentials (Optional):** C++ compiler toolchain (gcc/g++, python3, make) if building `pulsar-client` from source on unsupported architectures.

### Installation

```bash
# Clone repository
git clone https://github.com/fabogit/poc-nestjs-apache-pulsar.git
cd poc-nestjs-apache-pulsar

# Install dependencies using pnpm
pnpm install
```

> **Note on Native Dependencies:** `package.json` specifies `onlyBuiltDependencies: ["@nestjs/core", "@swc/core", "pulsar-client"]`. The `pulsar-client` package contains prebuilt C++ binaries for standard Linux/macOS architectures; verify that build permissions are enabled when prompted by pnpm.

### Environment Configuration

Create a `.env` file in the root directory:

```env
# Application Port
PORT=3000

# Apache Pulsar Service Connection URL
PULSAR_SERVICE_URL=pulsar://127.0.0.1:6650
```

### Running External Dependencies (Pulsar Cluster)

The local Pulsar cluster is declared in `docker-compose.yaml` and contains four services: ZooKeeper, Pulsar metadata initializer, BookKeeper (Bookie), and Broker.

```bash
# Start cluster containers in background
docker compose up -d

# Verify container health status
docker compose ps
```

Wait approximately 30–45 seconds for ZooKeeper health checks to pass and for `broker` to register listeners on ports `6650` and `8080`. You can verify broker readiness with:

```bash
curl -f http://localhost:8080/admin/v2/clusters
```

### Running the Application

```bash
# Development mode with watch and SWC compilation
pnpm run start:dev

# Production build
pnpm run build

# Start production server
pnpm run start:prod
```

### Testing Message Transmission

Send an HTTP `POST` request to trigger the production of 1,000 messages:

```bash
curl -X POST http://localhost:3000/ \
  -H "Content-Type: application/json" \
  -d '{"event": "UserRegistered", "userId": "usr_9482", "timestamp": "2026-11-08T23:00:00Z"}'
```

Inspect the application logs in your terminal. `AppConsumer` will stream the received payloads:

```log
[Consumer] LOG [2026-11-08T23:00:01.120Z] { event: 'UserRegistered', userId: 'usr_9482', timestamp: '2026-11-08T23:00:00Z' } 32:0:0
[Consumer] LOG [2026-11-08T23:00:01.125Z] { event: 'UserRegistered', userId: 'usr_9482', timestamp: '2026-11-08T23:00:00Z' } 32:0:1
```

### Running Tests

```bash
# Unit & integration tests
pnpm run test

# End-to-end tests (requires running Pulsar cluster or mocking)
pnpm run test:e2e

# Test coverage
pnpm run test:cov
```

---

## ⚡ Architectural Nuances & Production Considerations

1. **Dual Consumer Loop Execution:**
   In `src/pulsar/pulsar.consumer.ts`, `connect()` invokes the message consumption loop twice (`nextTick` and `await this.consume()`). In production, this should be refactored into a single background loop to avoid concurrent receive collisions.
2. **Graceful Shutdown Hooks:**
   The `pulsar-client` maintains native event loops and socket connections. Implementing `OnApplicationShutdown` in `PulsarProducerService` and `PulsarConsumer` is necessary to gracefully drain backlogs (`await producer.flush()`, `await consumer.close()`, and `await client.close()`) during SIGTERM terminations.
3. **Subscription Topology:**
   The default consumer uses subscription `'nestjs'` with default subscription type (`Exclusive`). When deploying multiple replicas in a containerized cluster (e.g. Kubernetes), change the subscription type to `Shared` or `Key_Shared` to enable parallel load balancing across pods.
4. **Ingress Loop Non-Blocking Optimization:**
   The `AppService.sendMessage` loop sequentially awaits 1,000 producer calls. For production ingest APIs, utilize batching (`Promise.all` or native Pulsar producer batching configurations) to avoid blocking the HTTP request thread.

---

## 📄 License & Author

* **License:** UNLICENSED (Proprietary / Educational PoC)
* **Author:** Developed by [@fabogit](https://github.com/fabogit).
