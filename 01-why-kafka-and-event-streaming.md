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

# 1. Why Kafka and event streaming

Imagine a payment service that must authorize a card, a fraud engine that scores the attempt, an accounting system that records the outcome, and a customer-notification service that tells the customer what happened. A direct call chain couples the uptime and latency of every downstream service to the payment request. If one destination is slow, callers either wait, fail, or build their own retry and buffering machinery.

Now imagine a retailer receiving orders from a storefront, updating inventory, routing fulfillment, adjusting prices, and learning which recommendations led to a purchase. These systems need the same business fact, but they do not need to run in lockstep or share one deployment cycle.

Event streaming gives these systems a durable, replayable path for communicating facts as they happen. Kafka is a distributed event streaming platform: applications publish records to named topics, Kafka stores those records in partitioned logs, and independent applications read at their own pace. The producer does not address a particular consumer. Each consumer group tracks its own progress, so a fraud engine and an audit pipeline can independently read the payment stream.

**What you will learn**

- Why payment and retail services benefit from durable asynchronous event distribution.
- How a business fact becomes a Kafka record that multiple services can read independently.
- Which Kafka terms organize the rest of the book.

## From command to event

A command asks a particular service to do something: “authorize payment 847.” An event states something that happened: “payment 847 was authorized for 12,450 cents.” Commands and events have different ownership and failure semantics. A payment API may accept a command synchronously, but the resulting event describes the outcome after the payment service has decided it.

Events should describe durable business facts, not transient implementation details. Prefer `PaymentAuthorized` with an event ID, payment ID, currency, amount in minor units, event time, and schema version over a vague `PaymentUpdate`. Do not put sensitive card data into the event just because Kafka can carry bytes; data minimization, access control, encryption, and retention are design responsibilities.

```mermaid
flowchart LR
  CMD["Authorize payment command"] --> PAY["Payment service"]
  PAY -->|PaymentAuthorized| TOPIC[("payments")]
  TOPIC --> FRAUD["Fraud scoring"]
  TOPIC --> LEDGER["Ledger projection"]
  TOPIC --> AUDIT["Audit and reconciliation"]
  TOPIC --> NOTIFY["Customer notification"]
```

Each downstream group can progress independently. Kafka retains data according to topic policy, not until every consumer has acknowledged every record. That distinction makes replay possible but means retention and consumer progress must be designed together.

## Why use Kafka here?

Kafka is useful when a system needs one or more of the following:

- **Decoupling:** Payment acceptance need not synchronously call every fraud, audit, and notification service.
- **Fan-out:** Many applications can derive their own views from the same immutable stream.
- **Replay:** A rebuilt fraud model or inventory projection can read retained history again, subject to retention and the selected start position.
- **Partitioned scale:** A topic can split work across partitions and brokers, with order preserved within each partition.
- **Durable replication:** Partition replicas can keep records available through some broker failures, according to the configured replication and acknowledgement policy.
- **Continuous processing:** Kafka Streams, consumers, and Connect can transform, join, aggregate, or move data as it arrives.

Kafka does not make every downstream action synchronous, exactly once, or globally ordered. It does not choose a correct business key, validate an application schema embedded in arbitrary bytes, guarantee that a database write and offset commit are atomic, or eliminate duplicate business events. Those outcomes require application design.

## The core picture

```mermaid
flowchart LR
  A["Finance / retail services"] --> P["Producer client"]
  P -->|Produce requests| B["Broker leaders"]
  B --> L[("Partition logs")]
  R["Follower replicas"] -->|fetch and replicate| B
  C["Consumer groups"] -->|Fetch requests| B
  C -->|commit next offsets| G["Group coordinator"]
  K["KRaft controller quorum"] -. "metadata and placement" .-> B
  X["Kafka Streams / Connect"] <--> B
```

The broker stores partition logs and serves produce/fetch requests. KRaft is the metadata consensus and controller system; it is not the path that copies ordinary payment or order records. Consumers pull data from brokers and maintain logical positions. Read [cluster architecture and KRaft](04-architecture-brokers-and-request-path.md) for the control-plane distinction and [replication and durability](12-replication-isr-and-high-watermark.md) for the acknowledgement boundary.

## The two recurring business systems

### Financial events

Use topics such as `payment-events`, `fraud-signals`, `trade-orders`, and `trade-executions` to separate event domains and access policies. A payment event might be keyed by `paymentId` to preserve its lifecycle order; trade orders use `orderId`, while executions use `instrumentId` when per-instrument ordering is the required invariant. A fraud engine may join recent payment activity with account and device state, then emit a risk signal. A ledger projection can independently rebuild from the event stream.

The design must define how duplicate submissions are identified, what “accepted” means, how reversals are represented, whether downstream effects are idempotent, and which systems are authoritative. Use integer minor units or explicit decimal representations for money. A Kafka commit is not a settlement, and an event in a topic is not proof that an external bank or database completed an action.

### Retail events

An order lifecycle can emit `OrderPlaced`, `InventoryReserved`, and `OrderShipped`. `order-events` is keyed by `orderId`; inventory state is keyed by `sku|warehouseId` so changes for one stock position are colocated. Those are different ordering requirements and belong in their respective topics.

A pricing application can combine order and inventory changes with a current product table. Recommendations can consume click, search, and purchase events without slowing down checkout. Retention, compaction, and replay policies should match the question each data set answers; see [log storage and retention](13-log-segments-retention-and-compaction.md) and [retail systems by design](33-retail-systems-by-design.md).

## A first-pass vocabulary

| Word | First useful meaning |
| --- | --- |
| Event / record | A serialized business fact carried by Kafka; Kafka stores bytes and record metadata. |
| Topic | A named stream divided into partitions. |
| Partition | An ordered log shard and the unit of replication and consumer-group assignment. |
| Key | Optional serialized bytes used by the producer to select a partition or by the application to identify an entity. |
| Offset | A logical position within one partition, not a cluster-wide sequence or byte address. |
| Broker | A Kafka server that handles client requests and hosts partition replicas. |
| Producer | A client that serializes, batches, and sends records to partition leaders. |
| Consumer group | A set of consumers that coordinate to divide partition work and store group offsets. |
| Lag | A measure of how far consumer progress is behind a chosen end boundary; exact meaning depends on the metric. |
| KRaft | Kafka's Raft-based metadata quorum and controller architecture. |

These are only starting definitions. Chapter 2 builds the event model; the [glossary](appendix-b-glossary.md) gives a wider index.

## What this book will do

We will follow one record from a Java application through serialization, partition selection, batching, a broker request, replication, a log segment, consumer fetch, processing, and offset commit. Then we will see how Kafka transactions, Streams, Connect, Admin, security, and operations build on those boundaries. The same chain will be applied to fraud detection and trading, and to orders, inventory, pricing, and recommendations.

## Key terms in this chapter

| Term | Meaning | First deep treatment |
| --- | --- | --- |
| Event | A durable statement that something happened in the business. | Chapter 2 |
| Topic | A named stream of records retained for independent readers. | Chapter 2 |
| Producer | A client that serializes and writes records to Kafka. | Chapter 7 |
| Consumer group | A set of consumers coordinating assignments and progress. | Chapter 8 |

## Anti-patterns to watch out for

- Modeling every command as an event. Commands request work; events report accepted facts, so publish outcomes only after the owning service decides them.
- Treating Kafka as a synchronous RPC replacement. Use request/response where the caller needs an immediate decision and use events for decoupled propagation.
- Putting secrets or unnecessary payment/customer data in payloads. Minimize fields and define retention and access controls before production.

## Best practices

- Give each event a stable identity, explicit event type, and unambiguous time and units.
- Name a system of record for each business invariant; Kafka transports facts but does not decide the truth.
- Design consumers for independent progress, replay, and duplicate delivery.

## Design checklist

- [ ] Is each record a fact with a clear owner, rather than an untracked command?
- [ ] Can finance and retail consumers evolve independently?
- [ ] Are privacy, retention, ordering, and replay requirements explicit?

## Summary

Kafka provides a durable, partitioned log that lets finance and retail services publish facts once and let independent consumers process them at their own pace. The design still depends on explicit event contracts, business ownership, and failure handling.

## Where to go next

The fastest orientation is [events, topics, partitions, keys, and offsets](02-events-topics-partitions-keys-offsets.md). If you are new to producer/consumer APIs, continue through [Java producers](07-java-producers.md), [consumers and groups](08-consumers-groups-offsets-and-rebalances.md), then [delivery guarantees](15-delivery-guarantees-idempotence-and-transactions.md).
