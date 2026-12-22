# Order Platform: event-driven microservices reference system

A working implementation of the patterns in the white paper: REST, GraphQL and Kafka
events across five services, each with its own PostgreSQL database.

```
client -> Gateway (YARP) --+-- REST -----> Orders.Api ----+  saga orchestrator
                           |                 | outbox     |
                           |                 v            v
                           |        Kafka: *.events, *.commands, *.dlq
                           |           |            |             |
                           |   Inventory.Service  Payments.Service  |
                           |                        | resilience    v
                           |                        v pipeline   projection
                           +-- GraphQL --> Query.Api (read model) <-+
                                      external payment provider (simulated)
```

## Run

Needs Docker with Compose. The first build downloads images and packages.

```bash
docker compose up --build -d
scripts/smoke.sh            # one order through REST, the saga and GraphQL
scripts/load.sh 1000 20     # 1000 orders, 20 in parallel
docker compose down -v      # stop and delete data
```

| Endpoint (port 8080) | Purpose |
|---|---|
| `POST /api/orders` | Place an order. Needs an `Idempotency-Key` header. Returns 202 |
| `GET /api/orders/{id}`, `GET /api/orders?limit=&cursor=` | Status, and keyset-paged list |
| `/graphql` | `order(id)`, `orders(first, after)` with `lines`, and subscription `orderUpdated(orderId)` |

Seeded stock: `SKU-001` to `SKU-005` (100,000 each) and `SKU-RARE` (1).

## Order flow

1. Orders saves the order, idempotency key and `OrderPlaced` in one transaction.
2. Inventory locks stock, then publishes `InventoryReserved` or `InventoryRejected`.
3. The saga sends `CapturePayment`; Payments calls the provider and publishes the result.
4. Success gives `Completed`. Failure sends `ReleaseInventory` (compensation) and gives `Cancelled`.
5. Query.Api projects every event into the read model and notifies GraphQL subscribers.

If a charge ends with an unknown outcome (timeout), Payments also sends `VoidPayment`, so a
cancelled order is never billed.

## Where each pattern lives

| Pattern | Code |
|---|---|
| Transactional outbox and relay | `BuildingBlocks/Outbox.cs` |
| Idempotent consumer (inbox) | `BuildingBlocks/Idempotency.cs` |
| Retry with backoff and jitter, dead-letter queue, parallel consumers | `BuildingBlocks/KafkaConsumerService.cs` |
| Idempotent, batched producer | `BuildingBlocks/KafkaPublisher.cs` |
| Saga orchestration and compensation | `Orders.Api/OrderSagaConsumer.cs` |
| Idempotency key, async request-reply, keyset pagination | `Orders.Api/Program.cs` |
| Row locking without overselling | `Inventory.Service/Inventory.cs` |
| Bulkhead, timeouts, retry, circuit breaker | `Payments.Service/Program.cs` |
| CQRS read model | `Query.Api/ReadModel.cs` |
| GraphQL DataLoader, depth and cost limits, subscriptions | `Query.Api/GraphQL.cs`, `Program.cs` |
| Gateway, rate limiting, load shedding, correlation id | `Gateway/Program.cs` |
| Health probes | `BuildingBlocks/Hosting.cs` |

Not included: GraphQL federation, event sourcing, gRPC, schema registry, distributed cache.

## Try the failure modes

```bash
# Provider down: orders cancel and stock is released
PROVIDER_FAILURE_RATE=1 docker compose up -d payments

# Service down: orders queue in Kafka and finish when it returns
docker compose stop inventory; scripts/smoke.sh; docker compose start inventory
```

## Scaling

Each topic has 12 partitions, so a consumer group can use up to 12 workers across all replicas.
`Kafka__ConsumerParallelism` sets workers per process (default 2; 12 for Payments, which waits on I/O).
For more, raise the partition count first, then add replicas. Next limits to expect: one database
write transaction per event, and the polling relay (replace with CDC such as Debezium). Several relay
instances for one database can reorder events, so keep one Orders, Inventory and Payments relay
active or move to CDC when you add replicas.

## Before production

- Add authentication and authorization (there is none), TLS, and real secrets.
- Take prices from a catalog service. This demo trusts the client's `unitPrice`.
- Replace `EnsureCreated` with EF Core migrations, and pin package versions in `Directory.Build.props`.
- Run Kafka with 3 brokers, replication factor 3 and `min.insync.replicas=2`.
- Alert on `*.dlq` and build a replay tool. Voids that fail during a long provider outage land there.
- Purge old outbox, inbox and idempotency rows on a schedule.
- Add OpenTelemetry tracing and metrics, and automated tests.
- Use Redis subscriptions if Query.Api runs more than one replica.

## Paper and Blazor sample

The preprint, its simulation code and a live Blazor UI sample are in [`research/`](research/README.md).
