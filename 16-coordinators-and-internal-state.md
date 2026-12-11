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

# 16. Coordinators and Kafka's internal state

A payment event in `payment-events` and the consumer group's progress through that event are different facts. The first is user data in a topic-partition. The second is coordinator state. Transactions add another state machine: whether a producer's writes and the input offsets they depend on become visible together. Kafka separates these responsibilities so that record storage, group membership, and transaction outcomes can each be coordinated and recovered according to their own rules.

This chapter follows three examples: a fraud group committing its progress, a payment processor atomically producing a fraud decision with its input offset, and retail workers sharing independent order-review records.

**What you will learn**

- How group, transaction, share, and KRaft-controller responsibilities differ.
- Where consumer progress and transactional outcomes are persisted.
- Which state boundaries matter during failures and recovery.

## What a coordinator coordinates

A coordinator is a broker-side service that owns a protocol and state machine. It is not the same as the KRaft controller, and it does not store the ordinary values from application topics.

| Coordinator domain | Coordinates | Example application concern |
| --- | --- | --- |
| Consumer group | Group membership, generations or member epochs, assignment protocol, heartbeats, and committed offsets | Which fraud worker owns a `payment-events` partition and where it should resume |
| Transaction | Transactional producer identity/epoch, participating topic-partitions, transaction outcome, and offset handoff | Whether a fraud decision and the input offsets that produced it commit together |
| Share group | Member coordination and per-record acquisition/outcome state | Which retail review worker currently holds an order-review record |

The KRaft controller owns cluster metadata mutations such as topic and replica assignments. A partition leader owns the ordinary append/read path for its partition. Coordinators own their protocol state. All three are broker-side responsibilities, but they are not interchangeable.

```mermaid
flowchart TB
  App["Payment or retail application"]
  App -->|Produce / Fetch| Data["User topic-partition leader"]
  App -->|Join / heartbeat / offset commit| Group["Group coordinator"]
  App -->|Begin / commit transaction| Txn["Transaction coordinator"]
  App -->|Acquire / acknowledge records| Share["Share coordinator and partition state"]
  Admin["Admin operation"] --> Controller["KRaft controller"]
  Controller -. "assignments and metadata" .-> Data
  Group -. "committed group state" .-> GLog[("__consumer_offsets state")]
  Txn -. "transaction state" .-> TLog[("__transaction_state")]
  Data -. "transaction markers and visibility" .-> UserLog[("User topic logs")]
```

The internal topic names above describe important persistence roles, not a recommendation to read or edit those topics as application data. Their partition counts, replication, cleanup, and feature behavior are broker-managed and release-sensitive.

## Group membership and offset progress are separate

A classic subscribed consumer joins a group and participates in assignment through its poll-driven client protocol. The broker-side group service tracks membership and assignment state. When application processing succeeds, the consumer may commit the **next** offset for each topic-partition. The coordinator persists that checkpoint so another member or a restarted process can resume.

The path has two different kinds of progress:

1. **Ownership progress:** membership changes and a rebalance determine which member may read a partition.
2. **Processing progress:** a committed next offset records where the group may resume.

An assignment does not mean every record assigned to a member has been processed. A commit does not prove that the external work has completed unless the application commits only after that work is durable.

```mermaid
sequenceDiagram
  participant W as Fraud worker
  participant GC as Group coordinator
  participant P as payment-events leader
  participant O as __consumer_offsets state
  W->>GC: Join / heartbeat / assignment protocol
  GC-->>W: Assigned topic-partitions
  W->>P: Fetch from current position
  P-->>W: Payment records
  W->>W: Score and durably record result
  W->>GC: OffsetCommit(next offset, partition)
  GC->>O: Persist group checkpoint
  GC-->>W: OffsetCommit response
```

The state owner in this checkout is the group coordinator service and its metadata manager, backed by the shared coordinator runtime and coordinator records. At a high level, the runtime routes work to the shard for the relevant coordinator partition, persists generated state changes, replays committed records into state, and completes operations according to their persistence boundary. The source divides protocol routing, domain validation, state management, persistence, and response completion among distinct components; a single class does not own the complete path.

### Java: process and commit a fraud batch

This fragment is intended for the owning consumer thread. It assumes `enable.auto.commit=false`, a configured `group.id`, and a destination whose `applyOnce` method atomically records `eventId` and the fraud result. The application-specific method is deliberately responsible for idempotency: a database success followed by an offset-commit failure can cause replay.

```java
ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(250));

for (ConsumerRecord<String, String> record : records) {
    String eventId = eventIdFrom(record.value());
    FraudDecision decision = score(record.key(), record.value());

    // Must atomically deduplicate eventId with storing the decision.
    fraudDecisionStore.applyOnce(eventId, decision);
}

if (!records.isEmpty()) {
    // Commits the next offsets for the partitions returned by this poll.
    consumer.commitSync(records.nextOffsets());
}
```

If any record fails before the commit, do not commit a position past it. When processing records concurrently, maintain per-partition completion and commit only the highest contiguous completed next offset. A rebalance can change ownership while work is in flight; stop work for revoked partitions and do not commit after ownership is lost. For the full consumer-thread and rebalance model, see [chapter 8](08-consumers-groups-offsets-and-rebalances.md).

## Transactions coordinate several Kafka operations

A transactional producer is not simply a producer with retries. The transaction coordinator tracks the producer's transactional identity and epoch, the partitions participating in the transaction, and the final outcome. The producer's protocol writes transaction metadata, data batches, and commit/abort markers through their respective coordinators and partition leaders.

For a consume-transform-produce workflow, the important atomic unit is:

```text
output records to Kafka
        +
input group's next offsets
        |
        v
one Kafka transaction: commit both, or abort both
```

The transaction coordinator's decision and the transaction markers in the involved partition logs are distinct from the user payload. A `read_committed` consumer hides aborted transactional records and respects the last stable offset. As a result, a consumer can see offset gaps, and an unresolved transaction can hold back the stable read boundary even when later records have been appended.

### Java: fraud result plus the input offsets

The producer below must be configured with a stable `transactional.id` for one logical worker slot. The consumer must have `enable.auto.commit=false`. `score` and the output mapping are application code; they must not perform an external side effect under the assumption that Kafka can roll it back.

```java
producer.initTransactions();
consumer.subscribe(List.of("payment-events"));

while (running) {
    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(250));
    if (records.isEmpty()) {
        continue;
    }

    producer.beginTransaction();
    for (ConsumerRecord<String, String> record : records) {
        FraudDecision decision = score(record.key(), record.value());
        producer.send(new ProducerRecord<>(
            "fraud-signals", decision.accountId(), decision.toJson()));
    }

    // Supply group metadata so Kafka can fence stale group ownership.
    producer.sendOffsetsToTransaction(
        records.nextOffsets(), consumer.groupMetadata());
    producer.commitTransaction();
}
```

This is a teaching outline, not a complete transaction error handler. It deliberately lets failures escape instead of treating every `RuntimeException` as safely abortable. Kafka producer exceptions can leave the transaction in different states: some failures are recoverable by aborting, while fencing or fatal errors require stopping or recreating the producer according to the public API contract. A production loop must classify failures and abort only when the producer state permits it; do not retry the same transaction blindly. Use `read_committed` on consumers that must not process aborted output. Transactional atomicity here covers Kafka output and Kafka offsets only; SQL, an HTTP payment provider, email, and object storage need their own idempotency or transaction strategy. See [chapter 15](15-delivery-guarantees-idempotence-and-transactions.md) and [financial design](32-financial-systems-by-design.md).

## Share groups coordinate record outcomes, not exclusive partitions

Classic groups divide partition ownership among members. Share groups instead let several members work on records from shared partitions, with per-record acquisition and outcomes. The share protocol includes membership/heartbeat operations, fetching/acquisition, and acknowledgement. An acquired record is protected by a time-limited lock; a released or expired record can become eligible for another attempt.

For retail order review, `ACCEPT` means the worker completed the job, `RELEASE` means another attempt may be appropriate, and `REJECT` marks a terminal outcome. These acknowledgements are not classic offset commits. External work still needs idempotency: the worker can update a search index and fail before Kafka has recorded the acknowledgement.

```mermaid
sequenceDiagram
  participant A as Review worker A
  participant B as Review worker B
  participant SC as Share-group broker state
  participant T as order-review topic
  A->>SC: Fetch/acquire records
  SC->>T: Read eligible records
  T-->>A: Record X with acquisition
  A->>A: Process X using orderId idempotency key
  A->>SC: ACCEPT X
  B->>SC: Fetch/acquire more eligible records
  SC-->>B: Record Y
  B->>SC: RELEASE Y after transient service failure
  Note over SC,B: Y may be delivered again after it becomes eligible
```

Share consumption is feature- and broker-version-sensitive. Confirm the cluster feature level, supported API versions, lock-duration policy, acquisition mode, acknowledgement mode, and delivery limits before relying on it. Do not copy classic consumer settings into a share consumer without checking whether they are supported.

## What persists where

| State | Stored as | Recovery meaning |
| --- | --- | --- |
| Payment or order facts | User topic-partition record batches | Replayable business history within the topic's retention/cleanup policy |
| Classic group offsets and membership metadata | Group coordinator records and coordinator state | The group's saved resume position and membership state |
| Transaction status | Transaction coordinator records/state | Whether transactional writes are committed, aborted, or still unresolved |
| Share-group progress/outcomes | Share-group coordinator and partition state | Record acquisition and acknowledged outcome state |
| Cluster topology/configuration | KRaft metadata log and materialized metadata image | Broker/controller view of topics, assignments, features, and other metadata |
| Database or provider effect | External system's own durable state | Not automatically included in Kafka's transaction or group commit |

These are not interchangeable logs. A record in `payment-events` does not update a consumer offset by itself. A committed offset does not mutate a payment. A KRaft metadata commit does not replicate the payment payload. A successful Kafka transaction does not commit an external provider charge.

## Failure boundaries and safe reasoning

| Symptom | Identify the owner before acting | Commonly unsafe shortcut |
| --- | --- | --- |
| Rebalance or lost partition | Consumer protocol, group membership, poll cadence, processing time | Commit stale progress after ownership was lost |
| Duplicate fraud decision | Producer retry vs duplicate business command vs consumer replay | Assume producer idempotence deduplicates all application events |
| Transactional output is delayed | Open transaction, coordinator availability, marker completion, `read_committed` LSO | Switch isolation to expose uncommitted data |
| Review job appears twice | Share acquisition expiry/release or external-effect ambiguity | Treat share acknowledgement as a database transaction |
| Cluster cannot create a topic | KRaft controller/quorum and metadata mutation | Diagnose it as a user-partition ISR failure |
| Group cannot commit an offset | Group coordinator ownership, authorization, partition state, request version | Reset all consumer offsets without recording existing checkpoints |

The useful trace is: identify the public client operation; identify its protocol request; locate the broker handler and owning coordinator service; follow the state manager and persisted record; then inspect the focused test that exercises the behavior. Exact behavior depends on protocol, feature, and failure state, so this chapter presents ownership boundaries rather than a complete state machine for every branch.

## Key terms in this chapter

| Term | Meaning | First deep treatment |
| --- | --- | --- |
| Group coordinator | Broker-side service that manages group membership and progress protocols. | Chapter 16 |
| Transaction coordinator | Broker-side service that tracks producer transaction state. | Chapter 16 |
| `__consumer_offsets` | Internal topic used to persist consumer group metadata and committed offsets. | Chapter 16 |
| `__transaction_state` | Internal topic used to persist transaction metadata. | Chapter 16 |

## Anti-patterns to watch out for

- Calling the KRaft controller a consumer-group coordinator. They own separate protocols and persisted state.
- Assuming a consumer offset is an application-topic record. It is coordinator state with its own lifecycle.
- Treating a Kafka transaction as atomic with a SQL database or payment provider. Kafka transactions cover Kafka writes and included offsets, not arbitrary external effects.

## Best practices

- Trace failures to the owning state machine: partition log, group coordinator, transaction coordinator, or controller.
- Make transaction error handling producer-state-aware; fatal fencing is not repaired by blindly retrying.
- Include external idempotency, outbox, or reconciliation for effects outside Kafka.

## Design checklist

- [ ] Does the workflow identify the authoritative state owner?
- [ ] Are committed offsets and record offsets tracked separately?
- [ ] Does transaction scope include every Kafka output that must be atomic?
- [ ] Are cross-system effects separately protected?

## Summary

Kafka coordinators own specific protocols and state, not all cluster state. Consumer groups, share groups, transactions, and KRaft metadata each have distinct ownership, persistence, and recovery boundaries.

## Where to go next

Continue with [operations and recovery](27-operating-and-recovering-clusters.md) for safe offset resets and failure handling, or use the [glossary](appendix-b-glossary.md) for coordinator terms.
