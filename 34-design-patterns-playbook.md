<!--
 Licensed to the Apache Software Foundation (ASF) under one or more
 contributor license agreements.  See the NOTICE file distributed with
 this work for additional information regarding copyright ownership.
 The ASF licenses this file to You under the Apache License, Version 2.0
 (the "License"); you may not use this file except in compliance with
 the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing, software
 distributed under the License is distributed on an "AS IS" BASIS,
 WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 See the License for the specific language governing permissions and
 limitations under the License.
-->

# 34. Design patterns playbook

Patterns help teams make explicit choices about consistency, ordering, retries, and state. A payment service that writes to a database and publishes to Kafka faces a different problem from a fraud scorer that transforms one Kafka topic into another. Reusing the right pattern clarifies which guarantees come from Kafka and which must come from the application.

**What you will learn**

- How to choose between notification, state transfer, event sourcing, and materialized views.
- How outbox, idempotency, retries, and sagas address cross-system failure.
- Which Kafka guarantees a pattern uses and which it cannot provide.

## Event contracts and derived state

| Pattern | Use it when | Kafka provides | Application must provide |
| --- | --- | --- | --- |
| Event notification | Consumers need to know a fact occurred | Durable fan-out by topic and group | Additional lookup and ownership rules |
| Event-carried state transfer | Consumers should operate without a callback to producer | Stored record bytes and replay | Schema compatibility and data minimization |
| Event sourcing | A domain's changes must be replayable history | Ordered partition log and retention policy | Command validation, concurrency control, snapshot strategy |
| CQRS/materialized view | Read shape differs from write model | Consumer/Streams processing and state stores | Freshness contract and rebuild procedure |
| Compacted topic as table | Latest keyed state is needed | Key-based compaction and tombstones | Complete event history elsewhere if required |
| Fan-out by consumer group | Multiple independent applications need the same stream | Each group tracks its own progress | Consumer identity and capacity |

Use `payment-events` as a fact stream keyed by `paymentId`. A ledger projection can consume it independently from fraud detection. For retail, `inventory-levels` can be a compacted latest-state view keyed by `sku|warehouseId`, while `inventory-movements` preserves the business movement history.

```mermaid
flowchart LR
  P[payment-api] --> E[(payment-events)]
  E --> F[fraud-scorer group]
  E --> L[ledger-service group]
  E --> A[compliance-archiver group]
  M[(inventory-movements)] --> S[Kafka Streams projection]
  S --> I[(inventory-levels compacted)]
  I --> W[storefront-web view]
```

## Coordinate database and Kafka writes

The transactional outbox writes the business row and an outbox event row in one database transaction. A relay or change-data-capture connector publishes the outbox row to Kafka. Publication can be repeated, so consumers still need an idempotency key.

```mermaid
sequenceDiagram
  participant API as payment-api
  participant DB as Database transaction
  participant R as Outbox relay
  participant K as payment-events
  participant L as ledger-service
  API->>DB: Update payment and insert outbox row
  DB-->>API: Commit both database rows
  R->>DB: Read unpublished event
  R->>K: Publish event using paymentId key
  K-->>R: Acknowledge
  L->>K: Consume and apply once by eventId
```

This Java sketch makes the destination contract explicit. The store implementation must insert the event ID and apply the ledger effect in one database transaction; Kafka does not supply that transaction.

```java
import org.apache.kafka.clients.consumer.ConsumerRecord;

record PaymentEvent(String eventId, String paymentId, long amountCents, String currency) {}

interface LedgerStore {
    // Must atomically deduplicate eventId and apply the posting.
    void applyOnce(PaymentEvent event);
}

final class LedgerHandler {
    private final LedgerStore store;

    LedgerHandler(LedgerStore store) {
        this.store = store;
    }

    void handle(ConsumerRecord<String, PaymentEvent> record) {
        PaymentEvent event = record.value();
        if (event == null || !record.key().equals(event.paymentId())) {
            throw new IllegalArgumentException("Invalid payment event identity");
        }
        store.applyOnce(event);
    }
}
```

For cross-service workflows, a saga records progress and compensating facts. An order may reserve inventory, authorize payment, then create a shipment. If shipment creation fails, compensation may release inventory and void the authorization. A saga is not a distributed ACID transaction; each step and compensation is a separate idempotent operation.

## Retries, dead letters, and payloads

Retry a transient failure only when repetition is safe. Blocking retries preserve a partition's processing order but hold progress. Retry topics free the original partition at the cost of delayed and potentially reordered work. A dead-letter topic is a quarantine with an owner, retention policy, alert, and redrive process.

The claim-check pattern stores a large object in a separately managed object store and publishes a small reference, checksum, size, and content type. It keeps Kafka records bounded but introduces an external availability and authorization dependency. Configure producer and broker record size limits consistently; a claim check is not a substitute for validating limits.

For request-reply over Kafka, use correlation IDs and bounded reply topics only when asynchronous decoupling is required. A synchronous HTTP call is usually simpler for low-latency request/response.

## Pattern selection guide

| Requirement | Starting pattern | Key decision |
| --- | --- | --- |
| Independent consumers need the same facts | Consumer group per application | Retention and consumer capacity |
| Current state rebuild is needed | Compacted state topic or Streams table | Keep audit history separately |
| Database update must publish an event | Transactional outbox plus idempotent consumer | Relay duplicates and cleanup |
| Multi-service process has compensations | Saga | State owner, timeout, compensation behavior |
| Poison record blocks ordered processing | Blocking retry or retry topic plus DLQ | Ordering versus throughput |
| External payload is very large | Claim check | Object lifecycle and access control |
| Read queries need a different shape | CQRS/materialized projection | Freshness and rebuild window |

## Key terms in this chapter

| Term | Meaning | First deep treatment |
| --- | --- | --- |
| Outbox | A database table written atomically with business state and later relayed to Kafka. | Chapter 34 |
| Idempotent consumer | A handler whose repeated processing does not repeat the business effect. | Chapter 15 |
| Saga | A sequence of local transactions with explicit compensating actions. | Chapter 34 |
| Claim check | A small record containing a reference to a separately stored large object. | Chapter 34 |

## Anti-patterns to watch out for

- Writing a database row and then publishing directly without an outbox. A crash between writes loses or duplicates the event.
- Calling Kafka exactly-once a guarantee for SQL or HTTP. Coordinate external effects with idempotency or an outbox.
- Retrying every exception indefinitely. Classify transient and permanent failures and cap retries.
- Using a compacted topic as the only audit log. Compaction may remove older values for a key.
- Replaying into a non-idempotent destination. A replay can repeat external effects.

## Best practices

- Write down key, ordering, idempotency, and replay requirements before selecting a pattern.
- Preserve event identity and source metadata through retries and dead-letter routing.
- Separate immutable business history from latest-state projections.
- Test crash points between each pair of side effects.

## Design checklist

- [ ] Which component owns each business invariant?
- [ ] Is each side effect idempotent across retries and replay?
- [ ] Does the pattern preserve the required per-key order?
- [ ] Is there a tested rebuild, redrive, and compensation path?

## Summary

Kafka patterns combine durable logs and independent consumer progress with application-level contracts. Choose the pattern by its failure boundary: Kafka can atomically coordinate Kafka records and offsets, but databases, HTTP systems, and business compensation still need explicit design.

## Where to go next

See [delivery guarantees](15-delivery-guarantees-idempotence-and-transactions.md), [financial systems](32-financial-systems-by-design.md), and [retail systems](33-retail-systems-by-design.md).
