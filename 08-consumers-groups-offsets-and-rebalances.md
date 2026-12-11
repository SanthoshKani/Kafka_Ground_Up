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

# 8. Consumers, groups, offsets, and rebalances

A Kafka consumer issues fetches and maintains a position for each partition it reads. With group-managed subscription, several consumer instances coordinate so each partition is assigned to one member in that group at a time. Separate groups have independent progress and can read the same retained records for different purposes.

**What you will learn**

- How classic groups distribute partitions and preserve independent progress.
- How consumer position differs from committed offset and how lag is measured.
- Why rebalances, side effects, and commits must be designed together.

## Queue-like work sharing and pub/sub fan-out

Suppose `payment-events` has six partitions:

```text
group payment-risk-v3:   risk-1 owns 0,1,2 | risk-2 owns 3,4,5
group ledger-projection: ledger-1 owns 0..5
group customer-notice:   notice-1 owns 0..5
```

Within one group, members share the partition work. Across groups, each group maintains its own offsets and can receive the topic independently. A group with more members than assigned partitions has idle members; consumer count alone does not create more partition-level parallelism.

```mermaid
flowchart LR
  Topic["payment-events<br/>partitions 0-5"] --> G1["Group: fraud scoring"]
  Topic --> G2["Group: ledger projection"]
  Topic --> G3["Group: customer alerts"]
  G1 -->|independent assignment and commits| W1["Fraud workers"]
  G2 -->|independent assignment and commits| W2["Ledger workers"]
  G3 -->|independent assignment and commits| W3["Alert workers"]
  Topic --> Share["Share group"]
  Share -->|record acquisition and outcomes| SW["Payment review workers"]
```

Classic consumer groups coordinate partition ownership and persist group offsets; Share Consumer groups distribute record-level work and track acknowledgements. These are different coordination and progress models even when they read the same topic.

`subscribe(...)` joins group management and participates in assignment/rebalances. `assign(...)` manually selects partitions and bypasses dynamic group assignment. Manual assignment can be useful for controlled replay or externally coordinated ownership, but the application then owns assignment changes and must avoid conflicting group offset behavior.

## Share Consumer: per-record work acknowledgements

The **Share Consumer** API supports a different work-sharing model from the classic consumer group. In a share group, multiple members can acquire records from the same partition; acquisition/record locks prevent another member from acquiring a record while its lock is active. Each record's outcome is acknowledged individually. This suits independent retail order-routing jobs or payment-review work where records can be processed concurrently without exclusive partition ownership.

```java
Properties properties = new Properties();
properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
properties.put(ConsumerConfig.GROUP_ID_CONFIG, "order-routing-workers-v1");
properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
properties.put(ConsumerConfig.SHARE_ACKNOWLEDGEMENT_MODE_CONFIG, "explicit");

try (ShareConsumer<String, String> consumer = new KafkaShareConsumer<>(properties)) {
    consumer.subscribe(Collections.singleton("order-routing-jobs"));
    while (running) {
        ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
        for (ConsumerRecord<String, String> record : records) {
            try {
                routeOrder(record.key(), record.value());
                consumer.acknowledge(record, AcknowledgeType.ACCEPT);
            } catch (TransientRoutingException retryableFailure) {
                consumer.acknowledge(record, AcknowledgeType.RELEASE);
            }
        }
        consumer.commitSync(Duration.ofSeconds(10));
    }
}
```

`routeOrder` and `TransientRoutingException` are application-defined. An explicit-acknowledgement consumer must acknowledge every record returned by a poll before polling again. `ACCEPT` records successful work; `RELEASE` makes work eligible for another attempt; `REJECT` is for terminally invalid work; `RENEW` can extend an eligible acquisition when supported/configured. Acknowledgements are not classic offset commits. The Share Consumer's `commitSync` sends staged acknowledgement outcomes and returns per-partition results.

An acquisition can expire if processing outlasts its lock. A retry or failed acknowledgement can cause the same business action to happen again, so external work must be idempotent by order/job identity. There is no global completion order across share-group members, even when records are fetched in partition-offset order. Share-group reset, isolation, lock, and acknowledgement behavior is configured through share-group semantics and is not a drop-in reuse of every classic consumer setting.

## The poll loop

`KafkaConsumer.poll` is more than “get the next messages.” With subscription, it drives the client's group membership, processes coordination and rebalance work, fetches data, and returns records to the application. The consumer is not thread-safe: one application thread should own poll, commit, seek, subscription, and close. `wakeup()` is the supported cross-thread mechanism for interrupting a blocking operation.

```java
Properties properties = new Properties();
properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "broker-a:9092,broker-b:9092");
properties.put(ConsumerConfig.GROUP_ID_CONFIG, "payment-risk-v3");
properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(properties)) {
    consumer.subscribe(Collections.singleton("payment-events"));
    while (running) {
        ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(250));
        processPaymentBatch(records);
        if (!records.isEmpty()) {
            consumer.commitSync(records.nextOffsets());
        }
    }
}
```

The sample assumes a single processing thread and a `running` flag managed by the application. In a real service, coordinate shutdown, preserve interruption, and make any external effects idempotent. `AUTO_OFFSET_RESET_CONFIG=earliest` is for the case where a group has no valid committed position or its position is out of range; it does not override an existing valid commit every time the application starts.

## Position versus committed offset

These are different state:

- **Position:** the next offset this running consumer expects to return for a partition. Polling can advance it as records are handed to the application.
- **Committed offset:** the group's persisted restart point for a partition, normally the next offset the consumer should read after restart or reassignment.

For a record at offset `50`, a commit of `51` means “resume at the next position after 50.” Use `ConsumerRecords.nextOffsets()` when committing a fully processed poll; it carries next-offset information and may also carry leader epoch metadata.

If an application processes a record but fails before committing, it can be delivered again. If it commits before processing is durable, a crash can skip work. This is the core at-least-once versus at-most-once trade-off; [chapter 15](15-delivery-guarantees-idempotence-and-transactions.md) details it.

## A safe synchronous process-then-commit pattern

```java
ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(250));
for (ConsumerRecord<String, String> record : records) {
    applyIdempotentPaymentProjection(record.key(), record.value());
}
if (!records.isEmpty()) {
    consumer.commitSync(records.nextOffsets());
}
```

This only protects the Kafka offset boundary. If the projection writes to an external database and succeeds but the commit fails, replay can repeat that write. Use a unique event ID/idempotent upsert or transactionally couple destination state and offset in the external system. Kafka transactions can atomically couple Kafka output records and consumed Kafka offsets, not arbitrary database effects.

If a batch partially succeeds and one record fails, do not commit the entire batch's next offsets. To process records concurrently, maintain per-partition completion and commit only the highest **contiguous** completed next offset. If offset 53 is still processing, committing 55 would skip it after recovery even if offset 54 completed.

## Rebalances and partition ownership

A **rebalance** changes which members own which topic-partitions. It can happen when members join or leave, fail, time out, subscriptions change, or partitions change. During group management, assignment and revocation callbacks are driven through poll activity. Eager and cooperative assignment protocols differ in how many partitions are revoked at once.

Use the rebalance listener to manage partition-scoped work:

- On revoke, stop admitting work for those partitions and commit/flush only progress that is safe.
- On assignment, initialize partition-local state and restore any required view.
- On lost assignment, assume ownership may already have moved; do not commit stale progress.

Long-running processing between polls can exceed `max.poll.interval.ms`, causing the member to leave the group and its partitions to be reassigned. `max.poll.records` bounds the number returned in one poll, not necessarily every byte the fetch client has buffered. Tune processing capacity and poll cadence together. For unpredictable work, use a carefully bounded worker pool and keep the consumer thread polling; track per-partition work, pause/resume partitions when needed, and never let commits run ahead of durable processing.

### Classic and consumer group protocols

The Java client supports two group protocols in this source version. They preserve the same application model—subscribe, poll, process, and commit—but coordinate membership and assignment differently.

| Behavior | `classic` | `consumer` (KIP-848) |
| --- | --- | --- |
| Assignment calculation | A client-side assignor runs for the group leader and shares the assignment with the coordinator. | A broker-registered assignor runs at the group coordinator; members reconcile assignment changes incrementally. |
| Group transition | Classic coordination can require a group-wide synchronization round; eager assignors revoke all partitions, while cooperative assignors can revoke only moved partitions. | Assignment changes can proceed without a single group-wide stop-the-world barrier; moved partitions still need safe handoff. |
| Relevant configuration | `partition.assignment.strategy`, `heartbeat.interval.ms`, and `session.timeout.ms` are client-side settings. | `group.remote.assignor` optionally selects a server-side assignor; heartbeat/session timing is controlled by broker-side group settings. |
| Default in this checkout | `classic`. | Opt in explicitly after the cluster's consumer-protocol feature is enabled. |

KIP-848 is generally available from Kafka 4.0, but client configuration alone does not enable the server capability. In this checkout, `group.version` is the cluster feature gate. The change does not alter record format, committed-offset format, or the `poll`/commit processing contract.

```mermaid
flowchart LR
    subgraph classic["Classic coordination"]
        A["Membership change"] --> B["Client group leader computes assignment"]
        B --> C["Coordinator sync round"]
        C --> D["Members apply assignment"]
    end
    subgraph consumer["Consumer protocol (KIP-848)"]
        E["Membership or subscription change"] --> F["Coordinator runs server assignor"]
        F --> G["Members reconcile assignment changes"]
        G --> H["Unmoved partitions can keep processing"]
        G --> I["Moved partitions hand off safely"]
    end
```

This is a conceptual comparison, not a packet trace. A cooperative classic assignor can avoid revoking partitions that do not move, but classic coordination still uses group-wide rounds.

```java
Properties properties = new Properties();
properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
properties.put(ConsumerConfig.GROUP_ID_CONFIG, "payment-risk-v3");
properties.put(ConsumerConfig.GROUP_PROTOCOL_CONFIG, "consumer");
properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

// For this protocol, do not also set the classic-only
// partition.assignment.strategy, heartbeat.interval.ms, or session.timeout.ms.
// group.remote.assignor is optional and must name a broker-registered assignor.
```

Treat protocol adoption as a compatibility change: verify the broker feature level, remove incompatible classic-only options, and test the same group ID with representative membership changes and offset progress. A mixed or incremental migration can still move partitions and invoke callbacks; it does not promise zero processing pause. The client API's `enforceRebalance` operation is not supported by the consumer-protocol implementation in this source version.

## What “lag” means

Consumer lag is commonly described as a difference between a partition's end boundary and consumer progress. The metric or tool may compare against the committed offset, current position, log end offset, or high watermark; check its definition. A simplified view is:

```text
log end offset:       10,250
consumer position:    10,100
committed next offset:10,050

position gap:           150
commit gap:              200
```

Lag is a symptom and a measurement, not a root cause. It may grow because producers outpace consumers, processing is slow, a hot partition dominates, a downstream system blocks, consumers are rebalancing, fetch is delayed, or a partition is unavailable. A low lag value does not prove business work has completed if offsets were committed too early.

For payment risk, alerting should distinguish an old event from a high record count: 10,000 records of low-value traffic may be fine, while a few seconds of payment-fraud delay may violate a response objective. For inventory, compare projection freshness against the checkout path's consistency requirement.

## Recovery and replay controls

Consumer APIs can seek, pause/resume partitions, inspect positions and committed offsets, and use time/offset metadata for replay plans. These operations change local fetch behavior or group checkpoint state; they are not interchangeable. An Admin offset reset or an application seek should be treated as an explicit replay/maintenance action and tested against the destination's idempotency strategy.

If the log start has advanced past a group's commit, the configured out-of-range/reset behavior matters. Resetting to earliest can only reach data still retained. A backup/archive or source-system reconciliation may be required for older history.

## Consumer checklist

- Use one consumer object from one application thread.
- Configure and document group identity, auto-commit policy, offset-reset behavior, and isolation level.
- Commit only offsets whose corresponding work is complete and durable.
- Ensure commits never pass unfinished work within a partition.
- Bound poll batch size and processing time relative to group liveness.
- Handle revocation, lost ownership, shutdown, and commit failures explicitly.
- Track lag and record age per partition, plus rebalance and downstream metrics.

```mermaid
sequenceDiagram
  participant C as fraud-scorer consumer
  participant G as Group coordinator
  participant P as payment-events partition
  C->>G: Join group and subscribe
  G-->>C: Assign partitions
  C->>P: Fetch from current position
  P-->>C: Records and offsets
  C->>C: Persist fraud decision
  C->>G: Commit next offset
  Note over C,G: On ownership change, revoke and stop committing old work
```

## Key terms in this chapter

| Term | Meaning | First deep treatment |
| --- | --- | --- |
| Consumer | A client that fetches and processes partition records. | Chapter 8 |
| Consumer group | Members that coordinate partition assignments and committed progress. | Chapter 8 |
| Commit | Saving the next offset from which the group should resume. | Chapter 8 |
| Rebalance | Reassignment of partitions when group membership or subscription changes. | Chapter 8 |
| Lag | Difference between a chosen log end boundary and consumer progress. | Chapter 8 |

## Anti-patterns to watch out for

- Committing before a durable fraud decision. A crash can skip the side effect, so commit only after it succeeds or use a Kafka transaction for Kafka-to-Kafka work.
- Doing long blocking work on the consumer thread. Poll deadlines can be exceeded and trigger reassignment; bound work or pause partitions safely.
- Committing an offset past an unfinished earlier record. Track contiguous completion per partition when processing concurrently.

## Best practices

- Keep one thread as the owner of each `KafkaConsumer` instance.
- Use manual commits when processing completion must control progress.
- Handle revocation, shutdown, retries, and replay as normal parts of the design.

## Design checklist

- [ ] Is the consumer count compatible with partition count and required parallelism?
- [ ] Does commit timing follow durable processing?
- [ ] Are lag, record age, poll cadence, and rebalance frequency monitored?
- [ ] Can duplicate delivery be handled safely?

## Summary

Classic consumer groups assign partitions to members and persist progress as committed offsets. Correct processing depends on matching commit timing to side effects, preserving per-partition completion order, and reacting safely to rebalances.

## Where to go next

Continue with [delivery guarantees and transactions](15-delivery-guarantees-idempotence-and-transactions.md), then see how Kafka Streams automates many stateful processing concerns in [chapter 17](17-kafka-streams-model.md).
