# ShopFlow — event-driven order processing

Final exam project, *Data-Intensive Application Development*.

ShopFlow is a small online shop backend. A customer places an order, the inventory reserves the
stock, the order is confirmed or rejected, and the customer is notified. The domain is simple on
purpose, so the project can focus on the data-intensive parts: replication, partitioning,
transactions, consistency, consensus and event-driven communication.

**Stack:** Java 21, Spring Boot 3.5, Spring Kafka, JdbcTemplate (plain SQL), PostgreSQL 16 (primary + streaming replica),
Apache Kafka 3.9 (3 brokers, KRaft), Docker Compose.

![architecture](docs/architecture.png)

## Components

| Component | Port | Responsibility |
|---|---|---|
| `order-service` | 8081 | REST API for orders. Saga steps 1 and 3. Writes go to the primary and reads go to the replica. Uses a transactional outbox. |
| `inventory-service` | 8082 | Products and stock. Saga step 2: reserves stock with row locks. Optimistic locking for admin updates. |
| `notification-service` | 8083 | Stateless consumer that "sends e-mails" about confirmed and rejected orders. |
| `common` | – | Event contracts, JSON codec, outbox writer and relay, idempotency store, Kafka topics and error handler. |
| `postgres-primary` | 15432 | Leader. Holds `orders_db` and `inventory_db` (one database per service). |
| `postgres-replica` | 15433 | Hot-standby follower. Asynchronous WAL streaming. Read-only. |
| `kafka-1..3` | 9092/9094/9096 | 3-node Kafka cluster in KRaft mode (each node is both broker and Raft controller). |
| `kafka-ui` | 8090 | Web UI for topics, partitions, consumer groups and messages. |

## Business flow (saga, choreography)

```
Client ──POST /api/orders──▶ order-service
   tx{ INSERT orders(PENDING), order_items, outbox(OrderCreated) }
            │ OutboxRelay ──▶ Kafka orders.events (key = orderId)
            ▼
     inventory-service  (consumer group "inventory-service")
   tx{ processed_events, SELECT … FOR UPDATE, UPDATE stock, stock_reservations, outbox(StockReserved|StockRejected) }
            │ ──▶ Kafka inventory.events
            ▼
       order-service  (consumer group "order-service")
   tx{ processed_events, UPDATE orders SET status=… WHERE status='PENDING', outbox(OrderConfirmed|OrderRejected) }
            │ ──▶ Kafka orders.events
            ▼
   notification-service  (consumer group "notification-service") → "e-mail" to the customer
```

## How the course topics are implemented

| Topic | Where it is in the code |
|---|---|
| **Foundations** (reliability, scalability, maintainability) | Stateless services that can scale out. Failures are handled through retries, a DLT, the outbox, replica fallback and the 3-broker cluster. Each concern has its own module. |
| **Data models & query languages** | Relational model with constraints (`CHECK stock >= 0`, FK, PK) in [db/](db). Plain SQL with joins, `GROUP BY` aggregation, partial and composite indexes ([OrderRepository](order-service/src/main/java/com/shopflow/order/service/OrderRepository.java)). Events are a document model stored as `JSONB` in the outbox. |
| **Storage & retrieval** | B-tree indexes `idx_orders_customer (customer_id, created_at DESC)` and the partial index `idx_outbox_unpublished … WHERE published_at IS NULL`. WAL is used for durability and replication. Kafka is an append-only log. |
| **Encoding & data formats** | JSON envelope with `eventId`, `eventType`, `schemaVersion`, `aggregateId`, `occurredAt` and `payload`. Dates are ISO-8601. Unknown fields are ignored, which gives forward and backward compatibility ([EventCodec](common/src/main/java/com/shopflow/common/json/EventCodec.java), [EventCodecTest](common/src/test/java/com/shopflow/common/json/EventCodecTest.java)). |
| **Replication** | PostgreSQL single-leader async streaming replication ([replica-entrypoint.sh](scripts/replica-entrypoint.sh)). Read/write routing ([DataSourceConfig](order-service/src/main/java/com/shopflow/order/config/DataSourceConfig.java)). Kafka topics use RF=3 with `min.insync.replicas=2` and `acks=all`. |
| **Partitioning** | `orders` and `order_items` are `PARTITION BY HASH` with 4 co-partitioned partitions each. Kafka topics have 3 partitions keyed by `orderId`, which keeps events for one order in order. Consumer groups split the partitions between instances. |
| **Transactions** | Local ACID transactions (`@Transactional`). Pessimistic locking with `SELECT … FOR UPDATE` in a fixed order to avoid deadlocks. Optimistic locking with a version column (HTTP 409). Guarded state transitions. |
| **Distributed systems** | The dual-write problem is solved with the outbox. Delivery is at-least-once, made safe by idempotent consumers. Retries and a dead-letter topic handle poison messages. Failure scenarios are demonstrated below. |
| **Consistency & consensus** | Eventual consistency through the saga, with no 2PC. Read-your-writes is available with `?consistency=strong`. Kafka KRaft uses Raft for controller election and metadata. ISR and leader election cover broker failures. |
| **Event-driven architecture** | Kafka pub/sub, 3 consumer groups, choreography saga, DLT topics, event envelope. |

## Running in IntelliJ IDEA

1. Start Docker Desktop.
2. **File → Open…** and pick the project folder. IntelliJ imports it as a Maven project, with JDK 21.
3. Start the infrastructure from a terminal in the project folder:
   ```bash
   docker compose up -d
   ```
   Wait about 20 s, then check that everything is healthy:
   ```bash
   docker compose ps
   ```
4. Pick the **All services** run configuration (top right) and press ▶. You can also run
   `OrderService`, `InventoryService` and `NotificationService` one by one.
5. Open [http/demo.http](http/demo.http) and run the requests. You can also use curl or the scripts below.
6. The Kafka UI is at http://localhost:8090.

To run everything in Docker without IntelliJ:
```bash
mvn package -DskipTests && docker compose --profile apps up -d --build
```

To reset all data:
```bash
docker compose down -v
```

## Demo scripts

| Script | What it shows |
|---|---|
| `scripts/concurrency-demo.sh` | 20 parallel orders for a product with stock 5. Exactly 5 are confirmed, the stock ends at 0 and is never oversold. |
| `scripts/optimistic-lock-demo.sh` | Two admins update the same product. The second one gets **409 Conflict** (the lost update is prevented). |
| `scripts/poison-message-demo.sh` | A malformed message lands in `orders.events.DLT` and does not block the partition. |
| `scripts/describe-topics.sh` | Partitions, leaders, replicas and ISR of each topic, plus the KRaft quorum status. |

### Failure scenarios (tested)

| Scenario | Command | Result |
|---|---|---|
| One Kafka broker dies | `docker stop kafka-2` | Orders still go through. Partition leaders move to the other brokers and ISR becomes 2/3. |
| The whole Kafka cluster is down | `docker stop kafka-1 kafka-2 kafka-3` | `POST /orders` still returns 202. The event waits in `outbox`. After `docker start …` the order is confirmed automatically. |
| The replica is down | `docker stop postgres-replica` | Reads fall back to the primary (`"readFrom":"primary (replica unavailable)"`). |
| A service crashes after the DB commit and before the Kafka offset commit | kill the process | The message is redelivered and `processed_events` turns it into a no-op. |
| Two instances of notification-service | run the `NotificationService (2nd instance :8084)` configuration | The consumer group rebalances and the 3 partitions are split between the instances. |

## REST API

```
POST /api/orders                      {"customerId","items":[{"sku","quantity"}]}  -> 202 {orderId, PENDING}
GET  /api/orders/{id}[?consistency=strong]
GET  /api/orders?customerId=alice
GET  /api/orders/stats
GET  /api/admin/partitions
GET  /api/admin/replication
GET  /api/products | /api/products/{sku}
POST /api/products                    {"sku","name","price","stock"}
PUT  /api/products/{sku}/stock        {"stock","expectedVersion"}  -> 409 on conflict
GET  /api/reservations/{orderId}
GET  /api/notifications               (port 8083)
```

## Repository layout

```
db/                     database schemas (run automatically on the primary at first start)
docker-compose.yml      PostgreSQL primary + replica, 3x Kafka (KRaft), kafka-ui, services (profile "apps")
docs/architecture.svg   architecture diagram (also .png)
common/                 events, codec, outbox, idempotency, Kafka config
order-service/  inventory-service/  notification-service/
scripts/                demo and replication scripts
http/demo.http          IntelliJ HTTP client requests
.run/                   IntelliJ run configurations
```
