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

# 15. Delivery guarantees, idempotence, and transactions

A payment service publishes a `PaymentCaptured` event to `payment-events`. The broker appends the record, but the response is lost in a network blip. The producer retries, and now the same capture is in the log twice. The `fraud-scorer` and `ledger-service` both read the topic. If the ledger posts each event it sees, the customer is debited twice. Nothing crashed, and no code was wrong in the usual sense. The problem is a delivery guarantee that nobody defined.

A retail example has the same shape. `shipment-service` reads `order-events`, produces a `ShipmentCreated` event to `shipment-events`, and then commits its input offset. If the process dies after the produce and before the commit, the restarted instance reads the order again and creates a second shipment event. A warehouse system downstream then sends a second truck.

These failures come from three different places: producer retries, consumer progress, and side effects outside Kafka. Kafka handles the first two inside its own boundary. It has an idempotent producer, which removes duplicates caused by producer retries, and transactions, which make a batch of writes and consumer offset commits visible atomically. Neither mechanism reaches into a database, an HTTP call, or an email. This chapter defines the guarantees precisely, explains the mechanisms in the client and the broker, and shows how to build correct consume-transform-produce loops for fraud decisions and shipments. It ends at the boundary where Kafka's guarantees stop and where application patterns must take over.

**What you will learn**

- The difference between at-most-once, at-least-once, and effectively-once delivery, and what Kafka does and does not promise for each.
- How the idempotent producer uses a producer ID, an epoch, and per-partition sequence numbers to detect duplicates and gaps, and what the broker keeps for that purpose.
- How a transactional producer uses `transactional.id`, the transaction coordinator, and control batches to commit or abort writes across partitions and consumer offsets.
- How `read_committed` and the last stable offset decide what a consumer may read.
- How epochs fence zombie producers, and which exceptions mean "abort and retry" and which mean "close the producer".
- How to write a transactional consume-transform-produce loop and an idempotent database consumer, and where exactly-once stops.

## 1. Three delivery guarantees, stated precisely

A **Producer** is a client that appends **Records** to a **Topic**. A **Consumer** reads records and tracks its position with an **Offset**. A **Commit** is the act of storing that position so that a restarted consumer can resume from it. A delivery guarantee describes what happens to each record across failures. It is a property of the whole chain: the producer's retry behavior, the broker's replication and acknowledgement, the consumer's commit timing, and the side effect that the application performs.

The three guarantees have precise meanings.

**At-most-once** means that a record is processed zero or one times. A record can be lost, but it is never applied twice. It happens when the consumer commits its offset before it finishes the work. If it crashes between the commit and the work, the work for that record never happens. A producer with `acks=0` also gives at-most-once delivery, because it does not wait for any broker response.

**At-least-once** means that a record is processed one or more times. Nothing is lost, but a record may be applied twice. It happens when the consumer finishes the work and then commits. If it crashes between the work and the commit, the next instance starts from the old offset and repeats the work. Most business systems use this guarantee, and they then make the processing idempotent so that a repeat has no extra effect.

**Effectively-once** means that duplicates happen at the transport level, but their effect is applied once. This is the outcome an application wants. Kafka can give a stronger form of it for Kafka-to-Kafka pipelines: transactions make a set of output writes and the input offset commit atomic, so that a `read_committed` consumer sees either all of the output and the new offsets, or none of it. The phrase "exactly-once" is often used for this. In this chapter, it always means that the result is visible exactly once within Kafka. It never means that an external system ran the side effect exactly once.

| Guarantee | Can records be lost? | Can records be duplicated? | What Kafka provides | What Kafka does not provide |
| --- | --- | --- | --- | --- |
| At-most-once | Yes | No | Producer `acks=0`; a consumer that commits before processing | Any protection against losing the work |
| At-least-once | No, once the producer receives an acknowledgement the record is replicated per its settings | Yes, after consumer crashes or producer retries without idempotence | Durable log, replication, consumer offsets | Idempotent side effects |
| Idempotent producer | No duplicates from producer retries within one producer session | Duplicates from separate `send()` calls for one business event remain | Producer ID, epoch, and sequence checks in the partition leader | Dedupe across application restarts without `transactional.id`, or across separate sends |
| Transactional (within Kafka) | No for committed transactions | No for `read_committed` consumers | Atomic visibility of output records and group offsets | Atomicity with a database, HTTP call, or email |
| Effectively-once (end to end) | No | Effect applied once | Building blocks above | Anything outside Kafka unless the destination enforces idempotence |

The producer side has a default that matters here. `acks` defaults to `all` in `ProducerConfig` (defined in the `org.apache.kafka.clients.producer` package), which means the leader waits for the in-sync replicas before it responds. A successful response with `acks=all` means that the record reached the replicas that the topic's `min.insync.replicas` setting requires. A response with `acks=1` means only that the leader appended the record. Chapter 12 explains the high watermark, which decides when a record becomes readable by consumers. A producer's acknowledgement is not the same as a consumer's visibility, and a transaction adds a third boundary, the commit marker.

On the consumer side, the order of processing and commit decides the guarantee. The following table shows the outcome of each crash point for one record.

| Order in the consumer loop | Crash after work, before commit | Crash after commit, before work | Guarantee |
| --- | --- | --- | --- |
| Commit, then process | Not applicable | Record is skipped | At-most-once |
| Process, then commit | Record is processed again | Not applicable | At-least-once |
| Process and commit as one atomic transaction (Kafka-to-Kafka) | Transaction aborts; nothing is visible | Transaction aborts; nothing is visible | Effectively-once within Kafka |

## 2. The idempotent producer

### 2.1 Why retries create duplicates

A producer sends a batch and waits for a response. If the network drops the response, the producer cannot tell whether the broker appended the batch. The safe thing to do is to resend it, and this is what `retries` and `delivery.timeout.ms` allow the producer to do. If the first attempt did reach the leader, the partition now holds the same records twice. Before idempotence, Kafka could not prevent that. The application could only add its own key-based dedupe.

The idempotent producer solves this for one producer session. The partition leader keeps enough state to recognize a retried batch and return the offsets of the original append, not append it again.

### 2.2 Producer ID, epoch, and sequence numbers

Three values identify each batch:

- **Producer ID**: a 64-bit number that identifies the producer. The client obtains it from the broker with an `InitProducerId` request. Without a `transactional.id`, the producer ID lasts only for that producer object's session. With a `transactional.id`, the transaction coordinator maps the ID to a stable producer ID across restarts (section 3.2).
- **Producer epoch**: a 16-bit counter that changes when the producer ID is re-initialized. The broker uses it to reject an older incarnation of the same producer ID.
- **Sequence number**: a per-topic-partition counter, starting at zero for each producer epoch. Each record in a batch takes the next sequence number, and the batch header carries the base sequence and the last sequence. The client assigns these numbers in `TransactionManager` (in the `org.apache.kafka.clients.producer.internals` package); `TransactionManager.sequenceNumber` returns the next value for a partition.

The broker validates these values before it appends a batch. The check lives in `ProducerAppendInfo` and `UnifiedLog` in the storage layer, and it runs once per batch on the partition leader.

### 2.3 Configuration and its constraints

`enable.idempotence` defaults to `true` in `ProducerConfig` for Kafka 4.x clients. The producer validates its dependencies at construction time:

| Config | Requirement for idempotence | Default in source | What happens if it conflicts |
| --- | --- | --- | --- |
| `enable.idempotence` | Set to `true` | `true` | If you set it explicitly with a conflicting value, the constructor throws `ConfigException`. If it is not set explicitly and a conflict exists, the client logs a message and disables idempotence |
| `acks` | `all` | `all` | Same rule as above |
| `retries` | Greater than zero | Set by `CommonClientConfigs` | Same rule as above |
| `max.in.flight.requests.per.connection` | At most `5` | `5` | Values above 5 throw `ConfigException` when idempotence is in use |

The silent disable is a risk. An application that sets `acks=1` for speed, without setting `enable.idempotence` explicitly, loses the guarantee without a visible error other than a log line. Set `enable.idempotence=true` explicitly in any producer where duplicates matter, so that a conflicting configuration fails at startup.

### 2.4 Broker-side producer state

The partition leader remembers the producers that write to it. `ProducerStateManager` (in the `org.apache.kafka.storage.internals.log` package) keeps one `ProducerStateEntry` per producer ID. Each entry holds the current producer epoch, the last sequence, and a short queue of recent batch metadata. The queue keeps at most `ProducerStateEntry.NUM_BATCHES_TO_RETAIN`, which is `5`. That number is why a producer may have up to five unacknowledged batches in flight: the broker can recognize a retry of any of them.

The state is written to snapshot files in the partition directory and rebuilt from the log when the partition loads. An entry that has been idle longer than `producer.id.expiration.ms` expires. Its default is `86400000` ms, which is one day, and it is defined in `TransactionLogConfig` in the `org.apache.kafka.coordinator.transaction` package. Expiry is a memory and cleanup policy. A producer that returns after expiry with a forgotten producer ID gets `UNKNOWN_PRODUCER_ID`, and the client handles that response with its own recovery logic.

### 2.5 The checks, case by case

The broker compares each incoming batch with the producer state of its partition. The result depends on the epoch and the sequence numbers.

| Case | Broker condition | Broker result | Client result |
| --- | --- | --- | --- |
| Next batch in order | Base sequence is last sequence plus one, same epoch | Appended; state updated | Success with offset |
| Retry of a retained batch | Same epoch and an exact match on the sequence range of one of the last 5 batches | Not appended. Response carries the offsets of the original batch (`UnifiedLog` returns the duplicate's metadata) | Success with the original offset |
| Retry of an older batch that is no longer retained | Sequence is behind the retained window | `DUPLICATE_SEQUENCE_NUMBER` | `Sender` completes the batch as successful, but without a valid offset or timestamp |
| Sequence gap | Base sequence is ahead of last plus one | `OUT_OF_ORDER_SEQUENCE_NUMBER`, raised as `OutOfOrderSequenceException` | Idempotent-only producer: the client retries in-flight batches to restore order. Transactional producer: the documented contract is to close the producer |
| Stale epoch | Producer epoch is older than the last seen epoch | `INVALID_PRODUCER_EPOCH`, raised as `InvalidProducerEpochException` | Transactional: the transaction is aborted and the producer re-initializes |

The duplicate-batch path is the one that matters most. The broker does not compare the record contents. It compares the producer ID, the epoch, and the sequence range. This is why a retry is safe, and it is also why a second `send()` of a different record for the same payment is not a duplicate. The second record has its own sequence number.

```mermaid
sequenceDiagram
  participant P as Producer (payment-api)
  participant L as Partition leader (payment-events-3)
  P->>L: ProduceRequest, producerId=4711, epoch=0, baseSeq=10, 2 records
  L->>L: Check sequence: 10 follows last seq 9, append
  L--xP: Response lost in network
  P->>L: Retry, same producerId, epoch, baseSeq=10
  L->>L: Batch range 10..11 found in retained state, not appended
  L-->>P: Success, original offsets
```

The diagram shows the duplicate case from the broker's point of view. The retry returns success with the same offsets as the first append. The producer does not see an error and does not need to know that a retry happened.

### 2.6 What idempotence does not do

The idempotent producer makes one promise: a batch that the producer retries inside one producer session is not appended twice. It does not promise more.

- It does not deduplicate two independent `send()` calls that describe the same business event. Each has its own sequence numbers, so both are appended. Use a stable event ID in the record and dedupe on the consumer side, as section 6 shows.
- It does not survive an application restart unless the producer uses a `transactional.id`. A restarted process gets a new producer ID, and the broker has no link between the old and new IDs.
- It does not protect consumers. A consumer that processes a record twice after a crash causes a duplicate effect that the producer cannot see.
- It does not make an HTTP call or a database write idempotent.

The following Java code is a payment-event publisher. It is idempotent for producer retries and keyed by `paymentId`, so that all events of one payment go to one partition in order.

```java
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;
import java.util.concurrent.Future;

public final class PaymentEventPublisher implements AutoCloseable {

    private static final String TOPIC = "payment-events";
    private final KafkaProducer<String, String> producer;

    public PaymentEventPublisher(String bootstrapServers) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        // Set explicitly: a conflicting config then fails at startup instead of silently disabling idempotence.
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 120_000);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        this.producer = new KafkaProducer<>(props);
    }

    /**
     * Sends one lifecycle event of a payment. The key is paymentId, so events of the same
     * payment share a partition and keep their order. The returned future reports the final
     * outcome after the producer has retried as needed.
     */
    public Future<?> publish(String paymentId, String eventJson) {
        return producer.send(new ProducerRecord<>(TOPIC, paymentId, eventJson));
    }

    @Override
    public void close() {
        producer.close();
    }
}
```

The producer is idempotent for its retries, so a lost acknowledgement does not produce a second `PaymentCaptured` event. The caller still has to inspect the future. A failed send, such as a delivery timeout, is returned there, and the application decides whether to republish. Because the publish method does not wait, the caller must handle failures in the future, not in a `catch` block around the method.

## 3. Transactions

### 3.1 What a transaction covers

An idempotent producer protects one partition's sequence. A transaction protects a set of writes. A transactional producer can write to many partitions and topics, and it can include the consumer group's input offsets in the same transaction. Consumers that read with `isolation.level=read_committed` see all of the writes and the offset commit, or none of them.

A transaction in Kafka covers only Kafka state: records in topics and committed offsets in the group coordinator. It does not coordinate a database or an external service. Section 7 covers what this means in practice.

### 3.2 transactional.id and initTransactions

A producer becomes transactional when it is given a `transactional.id` (`ProducerConfig.TRANSACTIONAL_ID_CONFIG`). The configuration documentation says that `enable.idempotence` is implied. The constructor enforces this: a `transactional.id` with idempotence disabled is a `ConfigException`.

The `transactional.id` names a logical producer slot, not a process. For a fraud worker, use a name such as `fraud-ledger-shard-0`, derived from the shard the worker owns. Generating a random ID at every start breaks the protection, because a restarted worker would not fence its previous incarnation. Two live processes must never share the same ID, because each initialization fences the other.

`initTransactions()` is the first transactional call. The client sends a `FindCoordinator` request with the transaction key type to find the transaction coordinator. The broker computes the coordinator partition from the ID, as section 3.4 shows. The client then sends `InitProducerId` with the `transactional.id`. The coordinator, implemented in `TransactionCoordinator` in the `kafka.coordinator.transaction` package, does four things for this ID:

1. Allocates a producer ID the first time the ID is seen, or returns the stored one.
2. Increments the producer epoch, so that any older incarnation of this ID is fenced.
3. Completes or aborts any transaction the previous incarnation left open.
4. Persists the new producer ID and epoch to the transaction log.

The epoch increment is the mechanism behind zombie fencing (section 3.9). After `initTransactions()` returns, the older producer, even if it still runs, can no longer write transactionally.

### 3.3 The transactional API

Five calls form the lifecycle. The table lists the purpose and the notable errors. The `KafkaProducer` documentation (in `org.apache.kafka.clients.producer`) is the reference for exact contracts.

| Method | What it does | Notes on failure |
| --- | --- | --- |
| `initTransactions()` | Finds the coordinator, obtains the producer ID and epoch, fences the previous owner of the ID | Blocks. A `TimeoutException` means the coordinator was not reachable within `max.block.ms`. Fatal errors are rethrown as `KafkaException` |
| `beginTransaction()` | Marks the start of a transaction on the client. It is local and does not contact the broker | Throws if a transaction is already open |
| `send(record)` | Adds the record to the open transaction. The client registers the partition with the coordinator before the first send to it | Asynchronous. Failures are reported by the future, or by the commit call, which fails with the first irrecoverable send error |
| `sendOffsetsToTransaction(offsets, groupMetadata)` | Adds consumer next offsets to the transaction. Pass `consumer.groupMetadata()` so that the group generation is checked | Blocking. The offsets take effect only when the transaction commits |
| `commitTransaction()` | Flushes pending sends, then asks the coordinator to commit | A `TimeoutException` is ambiguous: the commit may have reached the coordinator. Retrying `commitTransaction()` is safe. Aborting is not |
| `abortTransaction()` | Asks the coordinator to abort, so that written records are marked aborted | Valid after an abortable error. The application must rewind its consumer if it will reprocess input |

The client keeps its own state machine in `TransactionManager`. Its states include `UNINITIALIZED`, `INITIALIZING`, `READY`, `IN_TRANSACTION`, `PREPARED_TRANSACTION`, `COMMITTING_TRANSACTION`, `ABORTING_TRANSACTION`, `ABORTABLE_ERROR`, and `FATAL_ERROR`. The diagram below shows the path that application code follows. It omits some transient states.

```mermaid
stateDiagram-v2
  [*] --> UNINITIALIZED
  UNINITIALIZED --> READY: initTransactions()
  READY --> IN_TRANSACTION: beginTransaction()
  IN_TRANSACTION --> COMMITTING_TRANSACTION: commitTransaction()
  COMMITTING_TRANSACTION --> READY: commit complete
  IN_TRANSACTION --> ABORTING_TRANSACTION: abortTransaction()
  ABORTING_TRANSACTION --> READY: abort complete
  IN_TRANSACTION --> ABORTABLE_ERROR: abortable failure
  COMMITTING_TRANSACTION --> ABORTABLE_ERROR: abortable failure
  ABORTABLE_ERROR --> ABORTING_TRANSACTION: abortTransaction()
  IN_TRANSACTION --> FATAL_ERROR: fenced or unauthorized
  COMMITTING_TRANSACTION --> FATAL_ERROR: fenced or unauthorized
  FATAL_ERROR --> [*]: close() and recreate
```

A `FATAL_ERROR` state is terminal. Every later call raises the same error, and the only valid action is to close the producer and create a new one. An `ABORTABLE_ERROR` state can be recovered by aborting.

### 3.4 Transaction coordinator and the __transaction_state log

The transaction coordinator is a broker role, not a separate server. Each partition of the internal topic `__transaction_state` has a leader, and that leader acts as the coordinator for every transactional ID that hashes to the partition. The mapping is in `TransactionStateManager.partitionFor`:

```text
partition = abs(transactionalId.hashCode()) % transaction.state.log.num.partitions
```

`__transaction_state` is created with the settings from `transactionStateTopicConfigs` in `TransactionCoordinator`. The source sets `cleanup.policy=compact`, `unclean.leader.election.enable=false`, `compression.type=uncompressed`, and `min.insync.replicas` from `transaction.state.log.min.isr`. Its defaults, from `TransactionLogConfig`, are 50 partitions (`transaction.state.log.num.partitions`), a replication factor of 3 (`transaction.state.log.replication.factor`), and a minimum ISR of 2 (`transaction.state.log.min.isr`).

Every state change is written as a record before it takes effect. The key is `TransactionLogKey`, which contains the `TransactionalId`. The value is `TransactionLogValue`, which contains the producer ID, the previous and next producer ID and epoch, the timeout, the status, the participating topic partitions, the last update and start timestamps, and the client transaction version. Because the log is compacted, the latest record per ID survives. When a partition becomes leader, `TransactionStateManager` reads the log and rebuilds the in-memory state for its IDs. Chapter 16 covers this failover in detail.

### 3.5 Transaction states

The coordinator's transaction state is an enum, `TransactionState`, in the `org.apache.kafka.coordinator.transaction` package. The transitions below come from the state's own documentation and its valid-previous-state table.

```mermaid
stateDiagram-v2
  [*] --> EMPTY
  EMPTY --> ONGOING: AddPartitionsToTxn or AddOffsetsToTxn
  ONGOING --> ONGOING: more partitions or offsets
  ONGOING --> PREPARE_COMMIT: EndTxn(commit), decision logged
  ONGOING --> PREPARE_ABORT: EndTxn(abort), or timeout
  ONGOING --> PREPARE_EPOCH_FENCE: timeout, epoch being bumped
  PREPARE_EPOCH_FENCE --> PREPARE_ABORT: fenced, abort markers
  PREPARE_COMMIT --> COMPLETE_COMMIT: all markers acknowledged
  PREPARE_ABORT --> COMPLETE_ABORT: all markers acknowledged
  COMPLETE_COMMIT --> ONGOING: next transaction
  COMPLETE_ABORT --> ONGOING: next transaction
  COMPLETE_COMMIT --> DEAD: transactional ID expired
  COMPLETE_ABORT --> DEAD: transactional ID expired
  DEAD --> [*]
```

The diagram simplifies the valid transitions. The source also permits `EMPTY`, `COMPLETE_COMMIT`, and `COMPLETE_ABORT` to move directly to `PREPARE_ABORT` under transaction version 2, so that an uncertain client can always send an abort. The point to take from the diagram is the decision point. The coordinator logs `PREPARE_COMMIT` or `PREPARE_ABORT` before it writes any marker. After the decision is logged, the outcome is fixed, even if a broker restarts before the markers are written.

### 3.6 The commit protocol

The next diagram follows one transaction that writes to two partitions and commits a consumer offset. It is a consume-transform-produce transaction, which is the pattern that section 5 implements.

```mermaid
sequenceDiagram
  participant App as Application
  participant P as KafkaProducer
  participant TC as Transaction coordinator
  participant Dst as Output partition leaders
  participant GC as Group coordinator
  App->>P: beginTransaction()
  P->>P: Local state: IN_TRANSACTION
  P->>TC: AddPartitionsToTxn(ledger-postings-0)
  TC->>TC: EMPTY to ONGOING, logged
  P->>Dst: Produce transactional batch
  P->>TC: AddOffsetsToTxn(group)
  P->>GC: TxnOffsetCommit(next offsets, transactional)
  GC->>GC: Offsets held as pending transactional state
  App->>P: commitTransaction()
  P->>Dst: Flush remaining batches
  P->>TC: EndTxn(COMMIT)
  TC->>TC: ONGOING to PREPARE_COMMIT, logged (decision)
  TC->>Dst: WriteTxnMarkers(COMMIT), one control batch per partition
  TC->>GC: Write markers for the offsets partition
  TC->>TC: PREPARE_COMMIT to COMPLETE_COMMIT, logged
  TC-->>P: Commit complete
```

Three points follow from the protocol. First, the data is on the partition leaders from the start, but it stays invisible to `read_committed` consumers until the marker arrives. Second, the offsets are held in pending transactional state in the group coordinator. `OffsetMetadataManager` keeps them in `pendingTransactionalOffsets` until the outcome is known, so a crashed transaction never moves the group's committed position. Third, the commit decision is logged before any marker is written, so a coordinator failure during marker writing completes the commit later rather than losing it.

The client-side cost of this sequence grows with the number of partitions touched and the number of commits. Section 8 covers how to size transactions.

### 3.7 Control batches, markers, and aborted records

A **Commit** marker and an **Abort** marker are control records. The broker writes each one as a control batch in every partition the transaction touched. `ControlRecordType`, in the `org.apache.kafka.common.record.internal` package, defines `ABORT` as type 0 and `COMMIT` as type 1. A control batch is part of the log, so it has an offset. That offset is never returned to a consumer. This is why consumed offsets can have gaps: the consumer's client skips control batches in `CompletedFetch`, and the offset of the next data record is larger than the previous one plus one.

Consumers do not get a list of aborted records as records. A fetch response from a `read_committed` consumer carries the aborted transactions that overlap the returned range, each with its producer ID and first offset. `CompletedFetch` drops the records of those transactions as it reads them. Records of an aborted transaction stay in the log until retention or compaction removes them. The consumer simply never returns them.

### 3.8 read_committed, read_uncommitted, and the last stable offset

The consumer setting `isolation.level` (`ConsumerConfig.ISOLATION_LEVEL_CONFIG`) has two values. `read_uncommitted` is the default and returns every record, including records of open and aborted transactions. `read_committed` returns only records of committed transactions and non-transactional records.

To make `read_committed` safe without buffering on the consumer, the broker limits the fetch to the **last stable offset** (LSO). The fetch isolation `TXN_COMMITTED` in `FetchIsolation` selects this limit. The LSO is the first offset of the earliest transaction that is still open. If no transaction is open, the broker uses the high watermark. Records before the LSO are either committed or aborted, so the consumer can decide them locally. Records after the LSO wait.

The LSO has a cost. An open transaction holds back the LSO for every partition it wrote to, so every `read_committed` consumer of that partition stops advancing until the transaction completes. A long-running transaction, or a producer that has crashed without completing one, is therefore visible to the business as lag on read-committed consumers. Chapter 12 covers the high watermark. The LSO is the second boundary, and it is the one that transactions add.

### 3.9 Zombie fencing with epochs

A **zombie** is a producer instance that the application no longer wants to run, but that is still alive, for example after a long garbage-collection pause or a network partition. Without protection, the zombie could finish a transaction that a replacement has already superseded. Kafka prevents this with epochs.

The sequence below shows the normal fencing path for a fraud worker that paused for 60 seconds.

```mermaid
sequenceDiagram
  participant A as Worker A (epoch 4, paused)
  participant B as Worker B (new)
  participant TC as Transaction coordinator
  participant L as Partition leader
  B->>TC: InitProducerId(fraud-ledger-shard-0)
  TC->>TC: Epoch 4 to 5, open transaction aborted, logged
  TC-->>B: producerId, epoch 5
  A->>L: Produce batch, epoch 4 (resumed after pause)
  L-->>A: INVALID_PRODUCER_EPOCH (stale epoch)
  A->>TC: AddPartitionsToTxn or EndTxn with epoch 4
  TC-->>A: PRODUCER_FENCED
```

The two rejections come from different layers, and they lead to different exceptions. A produce request that carries a stale epoch fails in the partition leader's log validation. That error reaches the client as `InvalidProducerEpochException`, which `TransactionManager` treats as an abortable error. A coordinator request with a stale epoch fails as `PRODUCER_FENCED`, which the client treats as fatal, and it raises `ProducerFencedException`. Application code must handle both, because the first arrives on a `send()` and the second on a transactional call.

The epoch rules are stricter in transaction version 2. `transaction.version` is a cluster feature, not a producer setting. Under version 2, the epoch increments at each transaction boundary, so requests from an earlier transaction are rejected, not merely requests from an older incarnation. The broker's marker validation in `ProducerAppendInfo` uses `<=` for version 2 and `<` for earlier versions. Operators finalize the feature level with the `kafka-features` tool. The producer code does not need to change to benefit from it.

### 3.10 Timeouts and their interplay

Four timeouts bound a transaction. They interact, so set them together.

| Setting | Where | Default in source | Effect |
| --- | --- | --- | --- |
| `transaction.timeout.ms` | Producer (`ProducerConfig`) | `60000` ms | Maximum time a transaction stays open, counted from the first partition added. Requests above the broker maximum fail with `InvalidTxnTimeoutException` |
| `transaction.max.timeout.ms` | Broker (`TransactionStateManagerConfig`) | `900000` ms (15 minutes) | Upper bound for producer-requested timeouts |
| `transaction.abort.timed.out.transaction.cleanup.interval.ms` | Broker | `10000` ms | How often the coordinator scans for expired transactions and aborts them |
| `transactional.id.expiration.ms` | Broker | `604800000` ms (7 days) | An idle transactional ID with no state updates is eventually removed |

When a transaction expires, the coordinator sets the producer epoch to fence the old owner, moves the transaction to `PREPARE_ABORT`, and writes abort markers. The producer that owns the expired transaction gets a fencing error on its next transactional call, so the application must recreate it. A transaction that expires while the application is still processing a batch therefore costs more than one retry: the producer is fenced.

Set `transaction.timeout.ms` to cover the longest realistic batch and the commit, plus margin. Do not set it to the broker maximum to hide slow processing. Every second of an open transaction holds back the LSO on each of its partitions, and every `read_committed` consumer of those partitions waits. Section 8 covers this trade-off.

### 3.11 Errors and what your code must do

Transactional errors are not all the same. The client's exception hierarchy divides them by recovery. The table uses the class names from the `org.apache.kafka.common.errors` package. The `KafkaProducer` documentation gives the same guidance in its class-level example, and this table follows that contract.

| Exception | Base class | When you see it | What your code must do |
| --- | --- | --- | --- |
| `ProducerFencedException` | `ApplicationRecoverableException` | Another producer with the same `transactional.id` started, or a transactional request carried a stale epoch | Close the producer. Do not retry on it. Recreate the producer only after the other owner is confirmed stopped, or as a restart |
| `OutOfOrderSequenceException` | `ApiException` | A sequence gap on a transactional producer | Close the producer and recreate it, as the documented contract requires. For an idempotent-only producer it is recoverable, but ordering may break |
| `InvalidProducerEpochException` | `ApplicationRecoverableException` | A produce request used a stale epoch | Abort the transaction, rewind the input, and start again. The producer re-initializes its ID during the abort path |
| `TransactionAbortableException` | `ApiException` | The coordinator or client says the transaction cannot complete | Abort the transaction and retry the batch |
| `AuthorizationException` and `TransactionalIdAuthorizationException` | `AuthorizationException` | Missing ACL for the topic, group, or `transactional.id` | Fatal. Close the producer and fix the ACL |
| `InvalidTxnTimeoutException` | `ApiException` | `transaction.timeout.ms` exceeds `transaction.max.timeout.ms` | Configuration error. Fix the value |
| `TimeoutException` on `commitTransaction()` | `RetriableException` | The commit reply did not arrive in time | Retry `commitTransaction()`, up to a limit. Do not abort. If the limit is reached, close the producer and let the next start resolve the outcome |
| Other `KafkaException` | `KafkaException` | Any other error during the transaction | Abort the transaction, rewind the consumer to committed offsets, and retry |

Three cases in this table disagree with older guidance, and the source is the reference. First, `InvalidProducerEpochException` is abortable in the client code path, and its own documentation says to abort. Second, a sequence error on a transactional producer is documented as fatal, so close the producer. Third, `ProducerFencedException` is fatal on every path. The `TransactionManager` state machine is the code that enforces these outcomes, and its mapping is in `maybeTransitionToErrorState`.

## 4. Choosing the mechanism

Choose the least complex mechanism that protects the invariant you need.

| Need | Mechanism | Scope |
| --- | --- | --- |
| Producer retries must not duplicate a batch | `enable.idempotence=true` | One producer session |
| Stable identity across restarts, plus atomic writes across partitions | `transactional.id` with transactions | Kafka topics and group offsets |
| Consumers must never see aborted or open writes | `isolation.level=read_committed` on consumers | Consumers of transactional topics |
| Consumer work must not be repeated after a crash | Transaction (Kafka output) or idempotent side effect (external) | Depends on destination |
| Side effect in a database or external API | Idempotent consumer, inbox table, or transactional outbox | Destination-defined |

A transaction is not free. It adds a coordinator round trip per partition, a commit per batch, and a holdback on the LSO. Use it where the output is Kafka itself and the duplicate would be harmful: ledgers, aggregates, and routing decisions that other topics depend on. Use at-least-once with an idempotent consumer everywhere else. This covers most microservices.

## 5. Consume-transform-produce within Kafka

The consume-transform-produce loop reads input, applies a transformation, writes output, and commits the input offsets in one transaction. The loop is the same for the finance and retail use cases, so the code is factored into one reusable class. Each use case supplies a transformation function and its own configuration.

### 5.1 The relay class: configuration and the main loop

The first part holds the state and the main loop. The producer and consumer are created by the caller, so that the same class works with different groups and transactional IDs. Parts 5.1 and 5.2 are consecutive portions of one `ExactlyOnceRelay` source file; concatenate them in order before compiling.

```java
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.OutOfOrderSequenceException;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.WakeupException;

import java.time.Duration;
import java.util.List;
import java.util.function.Function;

/** Reads input topics, writes outputs and input offsets in one Kafka transaction per batch. */
public final class ExactlyOnceRelay {

    private static final int MAX_COMMIT_ATTEMPTS = 3;

    private final KafkaConsumer<String, String> consumer;
    private final KafkaProducer<String, String> producer;
    private final Function<ConsumerRecord<String, String>, List<ProducerRecord<String, String>>> transform;
    private volatile boolean running = true;

    public ExactlyOnceRelay(KafkaConsumer<String, String> consumer,
                            KafkaProducer<String, String> producer,
                            Function<ConsumerRecord<String, String>, List<ProducerRecord<String, String>>> transform) {
        this.consumer = consumer;
        this.producer = producer;
        this.transform = transform;
    }

    public void run(List<String> inputTopics) {
        try {
            // Fences any older instance that uses the same transactional.id and resolves its open transaction.
            producer.initTransactions();
            consumer.subscribe(inputTopics);

            while (running) {
                ConsumerRecords<String, String> batch;
                try {
                    batch = consumer.poll(Duration.ofMillis(500));
                } catch (WakeupException wakeup) {
                    if (running) {
                        throw wakeup;
                    }
                    break;
                }
                if (batch.isEmpty()) {
                    continue;
                }
                try {
                    producer.beginTransaction();
                    for (ConsumerRecord<String, String> input : batch) {
                        for (ProducerRecord<String, String> output : transform.apply(input)) {
                            producer.send(output);
                        }
                    }
                    // Commit the next positions only after every output send is part of the transaction.
                    producer.sendOffsetsToTransaction(batch.nextOffsets(), consumer.groupMetadata());
                    commitWithRetry();
                } catch (ProducerFencedException | OutOfOrderSequenceException | AuthorizationException fatal) {
                    throw fatal;
                } catch (KafkaException abortable) {
                    abortAndRewind(batch);
                }
            }
        } finally {
            try {
                producer.close();
            } finally {
                consumer.close();
            }
        }
    }

    public void stop() {
        running = false;
        consumer.wakeup();
    }
```

The loop begins with `initTransactions()`, which is required before any other transactional call. It also fences an older instance that might still be running, so this step must happen before the consumer joins the group and starts processing. The offsets come from `nextOffsets()`, not from the last record, because the committed position must be the offset of the next record to read. `sendOffsetsToTransaction` is called after all the sends and before the commit. Note that the consumer never calls `commitSync()`, because the offsets are committed only through the transaction. Auto-commit is disabled in the consumer configuration described in section 5.3.

The `catch` blocks are ordered on purpose. The fatal exceptions come first. They leave the producer in a state where no further transaction can succeed, so the loop closes it and rethrows, and the process exits or is restarted by its supervisor. Everything else is a `KafkaException`, which means the transaction can be aborted and the batch can be replayed.

### 5.2 The commit retry and the abort path

The second part handles the two ambiguous cases: a timed-out commit and an abortable failure. A timed-out commit may already have completed at the coordinator, so the code retries the same commit and never aborts. An abortable failure is safe to abort, and the consumer seeks to the start of the uncommitted batch so that it can be read again.

```java
    private void commitWithRetry() {
        for (int attempt = 1; ; attempt++) {
            try {
                producer.commitTransaction();
                return;
            } catch (TimeoutException e) {
                // The commit may have reached the coordinator. Retrying commitTransaction() is safe;
                // abortTransaction() would be wrong here.
                if (attempt == MAX_COMMIT_ATTEMPTS) {
                    // Not a KafkaException, so the run loop does not abort. The finally block closes both clients;
                    // the next start resolves the outcome through the same transactional.id.
                    throw new IllegalStateException("Commit outcome unknown after " + attempt + " attempts", e);
                }
            }
        }
    }

    private void abortAndRewind(ConsumerRecords<String, String> batch) {
        try {
            producer.abortTransaction();
        } catch (ProducerFencedException | OutOfOrderSequenceException | AuthorizationException fatal) {
            // An abort can itself reveal fencing. Let the run-loop finally block close the producer.
            throw fatal;
        }
        rewindToBatchStart(batch);
    }

    private void rewindToBatchStart(ConsumerRecords<String, String> batch) {
        // A rebalance can revoke a partition while the transaction is in flight.
        var assigned = consumer.assignment();
        for (var tp : batch.partitions()) {
            if (assigned.contains(tp)) {
                var records = batch.records(tp);
                if (!records.isEmpty()) {
                    consumer.seek(tp, records.get(0).offset());
                }
            }
        }
    }
}
```

The `TimeoutException` branch is the subtle one. `commitTransaction()` can raise `TimeoutException` when the reply is late, while the coordinator has already decided. The API contract says that retrying `commitTransaction()` is safe and that `abortTransaction()` is not, because the commit may already be in progress. After the retries are exhausted, the code throws an `IllegalStateException`, which is not a `KafkaException`, so the run loop does not abort; its `finally` block closes both clients. The outcome is resolved when a new producer with the same `transactional.id` initializes. The abort path also protects against an abort that reveals fencing, and the rewind uses only the partitions that are still assigned, because seeking an unowned partition is an error.

After an abort, the consumer's in-memory position is ahead of the failed batch. The example seeks to the first delivered record in each still-assigned partition so it can replay that batch. If a rebalance has revoked a partition, the new owner resumes from the group's committed position or its configured reset policy. Set `auto.offset.reset` deliberately for new groups.

### 5.3 Configuration and wiring for finance and retail

The third part creates the two use cases. Both use the same consumer settings and differ only in group, transactional ID, topics, and transform. The consumer is configured with `isolation.level=read_committed` so that it does not read transactions from upstream producers that aborted. Auto-commit is off, so that only the transaction commits offsets. The three Java blocks below are consecutive parts of one `RelayWiring` source file; concatenate them in order before compiling.

```java
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.List;
import java.util.Properties;

public final class RelayWiring {

    static ExactlyOnceRelay paymentsToLedger(String bootstrap, String transactionalId) {
        return build(bootstrap, "payment-ledger", transactionalId, RelayWiring::paymentPostings);
    }

    static ExactlyOnceRelay ordersToShipments(String bootstrap, String transactionalId) {
        return build(bootstrap, "shipment-projection", transactionalId, RelayWiring::shipmentEvents);
    }

    private static ExactlyOnceRelay build(String bootstrap, String groupId, String transactionalId,
            java.util.function.Function<ConsumerRecord<String, String>, List<ProducerRecord<String, String>>> transform) {
        Properties cp = new Properties();
        cp.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        cp.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        cp.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        cp.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, IsolationLevel.READ_COMMITTED.toString());
        cp.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 200); // bounds transaction size, see section 8
        cp.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        cp.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        Properties pp = new Properties();
        pp.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        // A stable name per worker slot, never a random value: a restart must fence its predecessor.
        pp.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, transactionalId);
        pp.put(ProducerConfig.TRANSACTION_TIMEOUT_CONFIG, 30_000);
        pp.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        pp.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);

        return new ExactlyOnceRelay(new KafkaConsumer<>(cp), new KafkaProducer<>(pp), transform);
    }
```

The transactional ID and the consumer group are the two identities that the relay uses. The transactional ID must be unique among concurrently running producers. The group is shared by all members of a consumer group, and its committed offsets are what the transaction updates. The `transaction.timeout.ms` value is 30 seconds here, which is shorter than the default, because a relay batch of 200 records should finish well within that. The actual number depends on the transform and must be measured.

The transforms are defined in the next part.

```java
    // Finance: a captured payment becomes a balanced debit/credit pair.
    record LedgerPosting(String ledgerAccountId, String paymentId, String side,
                         long amountMinor, String currency) {
        String toValue() {
            return "%s|%s|%d|%s".formatted(paymentId, side, amountMinor, currency);
        }
    }

    static List<ProducerRecord<String, String>> paymentPostings(ConsumerRecord<String, String> input) {
        // The example payload is CAPTURED|amountMinor|currency; real services validate a versioned schema.
        String[] fields = input.value().split("\\|", -1);
        if (!input.topic().equals("payment-events") || fields.length != 3 || !fields[0].equals("CAPTURED")) {
            return List.of();
        }
        long amountMinor = Long.parseLong(fields[1]);
        if (amountMinor <= 0) {
            throw new IllegalArgumentException("Captured amount must be positive");
        }
        String currency = fields[2];
        var debit = new LedgerPosting("cash-clearing", input.key(), "DEBIT", amountMinor, currency);
        var credit = new LedgerPosting("merchant-receivable", input.key(), "CREDIT", amountMinor, currency);
        return List.of(
            new ProducerRecord<>("ledger-postings", debit.ledgerAccountId(), debit.toValue()),
            new ProducerRecord<>("ledger-postings", credit.ledgerAccountId(), credit.toValue()));
    }

    // Retail: an order event becomes a shipment event with the same orderId key, so shipment order is kept.
    static List<ProducerRecord<String, String>> shipmentEvents(ConsumerRecord<String, String> input) {
        if (!input.value().startsWith("ORDER_PAID|")) {
            return List.of();
        }
        return List.of(new ProducerRecord<>("shipment-events", input.key(), "SHIPMENT_CREATED|" + input.key()));
    }
```

The finance transform writes two postings per captured payment: a debit and a credit. Both go into the same transaction, so a `read_committed` reader of `ledger-postings` never sees one side without the other. Amounts are `long` minor units, and postings are keyed by `ledgerAccountId`. This stateless example assumes `payment-events` contains validated capture outcomes; a fraud decision that joins prior `fraud-signals` needs stateful processing, which Chapter 17 discusses.

The retail transform keeps the `orderId` as the key, so the shipment events for one order stay in one partition and in order. Both transforms are pure functions of one input record. That property matters. If a transform depends on other records, the relay's replay after an abort must reproduce the same output, which requires that state be in the transaction or the store, not in memory.

The usage that starts the two relays follows.

```java
    public static void main(String[] args) {
        ExactlyOnceRelay relay;
        String inputTopic;
        if (args.length > 0 && args[0].equals("retail")) {
            relay = ordersToShipments("localhost:9092", "shipment-worker-shard-0");
            inputTopic = "order-events";
        } else {
            relay = paymentsToLedger("localhost:9092", "payment-ledger-shard-0");
            inputTopic = "payment-events";
        }
        Runtime.getRuntime().addShutdownHook(new Thread(relay::stop));
        relay.run(List.of(inputTopic));
    }
}
```

The relay runs in the main thread, and shutdown calls `stop()`. The `stop()` method sets the flag and calls `consumer.wakeup()`, which is the only consumer method that is safe to call from another thread. The `wakeup()` interrupts a blocked `poll()`, so the loop ends promptly. The producer is closed by the run loop itself, so shutdown does not race with an open transaction in another thread. If the process is killed during a transaction, the open transaction expires or is aborted when the next instance initializes.

## 6. At-least-once with an idempotent consumer

Not every consumer writes to Kafka. The shipment-service in the retail system updates a relational database that the warehouse UI reads. A database write cannot be part of a Kafka transaction, so the consumer uses at-least-once delivery. It commits its Kafka offsets after the database commit. A crash between the two causes a replay. The consumer makes the replay harmless with an idempotency key table in the same database transaction as the business write.

The database objects are shown first, as SQL in a comment, because they are created by the migration tool of the service, not by Kafka. The two Java blocks below are consecutive parts of one `ShipmentEventConsumer` source file; concatenate them in order before compiling. This example uses PostgreSQL's `ON CONFLICT` syntax so duplicate detection does not depend on a vendor-specific JDBC exception subclass.

```text
-- Created by the service's migration (for example, a Flyway script). Shown here for reference.
-- processed_events: one row per event that has been applied. The key is the producer's event ID.
CREATE TABLE processed_events (
    event_id      VARCHAR(64) PRIMARY KEY,
    processed_at  TIMESTAMP   NOT NULL
);

-- shipment_status_history: the business effect. Append-only, one row per applied event.
CREATE TABLE shipment_status_history (
    event_id    VARCHAR(64) PRIMARY KEY REFERENCES processed_events (event_id),
    order_id    VARCHAR(64) NOT NULL,
    status      VARCHAR(32) NOT NULL,
    applied_at  TIMESTAMP   NOT NULL
);
```

The Java consumer below applies one record in one database transaction. The key insert and the effect insert commit together, so a row in the key table always has its effect, and a replay finds the key and skips the effect.

```java
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.header.Header;

import javax.sql.DataSource;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;

public final class ShipmentEventConsumer {

    private static final String INSERT_KEY =
        "INSERT INTO processed_events (event_id, processed_at) VALUES (?, CURRENT_TIMESTAMP) "
            + "ON CONFLICT (event_id) DO NOTHING";
    private static final String INSERT_EFFECT =
        "INSERT INTO shipment_status_history (event_id, order_id, status, applied_at) "
            + "VALUES (?, ?, ?, CURRENT_TIMESTAMP)";

    private final KafkaConsumer<String, String> consumer;
    private final DataSource dataSource;

    public ShipmentEventConsumer(KafkaConsumer<String, String> consumer, DataSource dataSource) {
        this.consumer = consumer;
        this.dataSource = dataSource;
    }

    /** Polls, applies each record in its own database transaction, then commits Kafka offsets. */
    public void pollOnce() throws SQLException {
        ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
        for (ConsumerRecord<String, String> record : records) {
            applyOnce(record);
        }
        // Commit only after every database commit in this batch. A crash before this line replays the
        // batch, and the key table skips what was already applied.
        if (!records.isEmpty()) {
            consumer.commitSync();
        }
    }
```

The consumer commits after the database work, which is the at-least-once ordering. The commit is synchronous so that a failure is visible before the next poll. A `CommitFailedException` after a rebalance means that the batch will be replayed by the new owner, and the key table makes that safe.

```java
    private void applyOnce(ConsumerRecord<String, String> record) throws SQLException {
        // Event ID is set by the producer and survives retries and replays. The partition and offset do not
        // identify a business event: a producer retry at a new offset would look like a new event.
        String eventId = requiredHeader(record, "event-id");
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try (PreparedStatement key = connection.prepareStatement(INSERT_KEY);
                 PreparedStatement effect = connection.prepareStatement(INSERT_EFFECT)) {
                key.setString(1, eventId);
                if (key.executeUpdate() == 0) {
                    connection.rollback();                // this event ID already has a durable effect
                    return;
                }
                effect.setString(1, eventId);
                effect.setString(2, record.key());
                effect.setString(3, record.value());
                effect.executeUpdate();
                connection.commit();
            } catch (SQLException e) {
                connection.rollback();
                throw e;                                  // other failures stop the batch; offsets are not committed
            }
        }
    }

    private static String requiredHeader(ConsumerRecord<String, String> record, String name) {
        Header header = record.headers().lastHeader(name);
        if (header == null || header.value() == null) {
            throw new IllegalArgumentException("Missing header " + name + " at offset " + record.offset());
        }
        return new String(header.value(), StandardCharsets.UTF_8);
    }
}
```

The key insert and the effect insert are in one database transaction. The example uses PostgreSQL's `ON CONFLICT DO NOTHING`; a zero update count means the event ID was already applied, so the transaction rolls back without repeating the effect. Because the key insert is the first statement, a duplicate does no business work. Any other SQL failure stops the batch without committing offsets, so the record is retried later.

Two design points make this correct. The idempotency key is a business identifier (`event-id`), set by the producer and carried in a header, not the record's offset. Offsets change when a producer retries under a new producer session, and when a topic is rebuilt, so they are not stable business identifiers. The second point is that `processed_events` must be inside the same database transaction as the effect. If the key were committed separately, a crash between the two commits would skip the effect permanently.

This consumer does not use `read_committed`, and it does not need it, because it reads plain records. If the upstream producer is transactional, add `read_committed` to the consumer configuration. Then aborted upstream writes are never applied.

## 7. Where exactly-once stops

Kafka's guarantee ends at its own boundary. Every effect outside that boundary needs its own mechanism. The following table lists the usual cases.

| Effect | Inside Kafka transaction? | What to use |
| --- | --- | --- |
| Records in another Kafka topic | Yes | Transactional producer with `sendOffsetsToTransaction` (section 5) |
| Row in a relational database | No | Idempotent consumer with a key table in the same database transaction (section 6), or a transactional outbox |
| HTTP call to a payment provider | No | The provider's idempotency key, derived from `paymentId`, plus a stored response |
| Email or push notification | No | An outbox or a dedupe record with a unique event ID before the send. An email that was sent cannot be unsent |
| Write to a cache or search index | No | Idempotent upsert keyed by a stable ID, with version or timestamp checks |

Two patterns cover most of the external cases.

**The transactional outbox.** The service writes its business change and an event row in the same database transaction. A separate publisher reads the outbox table and produces the events to Kafka. The business change and the event cannot diverge, because they commit together. The publisher can produce the same event more than once if it crashes after producing and before marking the row, so the producer uses idempotence and the event carries a stable ID. A minimal outbox table, with the transactional write in SQL, looks like this.

```text
-- In one database transaction, with the payment update:
UPDATE payments SET status = 'CAPTURED' WHERE payment_id = ?;
INSERT INTO outbox (event_id, aggregate_id, topic, payload, created_at)
VALUES (?, ?, 'payment-events', ?, CURRENT_TIMESTAMP);
COMMIT;
-- A relay later selects unpublished rows in event_id order, produces each one with
-- key = aggregate_id, and marks it published only after the producer's send future completes.
```

**The idempotent consumer.** The pattern in section 6 applies whenever a consumer writes to a database. The key table makes replay a no-op. This is the default for at-least-once processing with external effects.

The finance use case shows where the boundary falls. The fraud decision and the ledger posting to `ledger-postings` are inside Kafka, so the transactional relay makes them atomic. If `ledger-service` then writes the same postings to its own database, that write is outside Kafka. The ledger consumer must apply each posting idempotently, keyed by a posting ID, in the same database transaction as the ledger row. A transactional relay alone does not prevent a double posting when `ledger-service` restarts.

The same boundary applies to the retail system. An order routed to a warehouse can be reserved in the inventory database with a conditional update, not with Kafka ordering. Kafka orders records within a partition. It does not serialize two services that update the same row through unrelated paths.

## 8. Cost, sizing, and tuning

A transaction has a fixed overhead per commit. That overhead includes the coordinator round trips for `AddPartitionsToTxn`, `AddOffsetsToTxn`, and `EndTxn`, the marker writes to every partition touched, and the state log writes. The following guidance is operational, not enforced by the broker. Measure it on your workload.

- **Batch size per transaction.** The relay processes one `poll()` batch per transaction. Increasing `max.poll.records` reduces overhead per record but increases the work repeated after an abort and the time the LSO is held back. Start with a batch that commits in well under `transaction.timeout.ms`.
- **Partitions per transaction.** Each new output partition adds an `AddPartitionsToTxn` round trip and a marker. A transaction that fans out to many partitions costs more than one that writes to a stable, small set.
- **One producer per shard.** A producer has one open transaction at a time. Run one relay per shard with its own `transactional.id`, rather than sharing one producer across threads.
- **Commit latency.** `commitTransaction()` flushes and then waits for the coordinator. Measure it separately from `send()` latency. The producer exposes cumulative transaction timing counters in the `producer-metrics` group, named `txn-init-time-ns-total`, `txn-begin-time-ns-total`, `txn-send-offsets-time-ns-total`, `txn-commit-time-ns-total`, and `txn-abort-time-ns-total`. They are totals, so compute rates over an interval.
- **LSO holdback.** Every second of open transaction is a second in which `read_committed` consumers of its partitions do not advance. Keep external calls out of the open-transaction window. Call the payment provider before the transaction begins, store the result, and then include the result in the transaction.

Kafka Streams can run this loop for you with the `processing.guarantee` setting `exactly_once_v2` (`StreamsConfig.EXACTLY_ONCE_V2`). Chapter 17 covers that model. The relay in this chapter is the same mechanism, written by hand, so that its failure handling is visible.

## Key terms in this chapter

| Term | Meaning | First covered in depth |
| --- | --- | --- |
| Producer | Client that appends records to topics | [Chapter 7](07-java-producers.md) |
| Consumer | Client that reads records and manages its position | [Chapter 8](08-consumers-groups-offsets-and-rebalances.md) |
| Offset | Position of a record within a partition | [Chapter 2](02-events-topics-partitions-keys-offsets.md) |
| Commit | Stored consumer position for a group, or a transactional write outcome | [Chapter 8](08-consumers-groups-offsets-and-rebalances.md) |
| At-least-once | Each record is processed one or more times; duplicates are possible | This chapter, section 1 |
| Idempotent producer | Producer that uses producer ID, epoch, and sequence numbers to prevent retry duplicates | This chapter, section 2 |
| Producer ID | Number that identifies a producer session or a transactional ID | This chapter, section 2.2 |
| Producer epoch | Counter that fences older incarnations of a producer ID | This chapter, section 2.2 |
| Sequence number | Per-partition counter for each record in a producer epoch | This chapter, section 2.2 |
| `transactional.id` | Stable name for a logical producer slot, used for fencing and transactions | This chapter, section 3.2 |
| Transaction coordinator | Broker role that owns transaction state for a set of transactional IDs | This chapter, section 3.4 |
| `__transaction_state` | Internal compacted topic that persists transaction state | This chapter, section 3.4 |
| Control batch | Log batch holding a commit or abort marker, never returned to consumers | This chapter, section 3.7 |
| Last stable offset (LSO) | Offset below which `read_committed` consumers may read | This chapter, section 3.8 |
| Zombie | A producer instance that has been superseded but is still running | This chapter, section 3.9 |
| Fencing | Rejecting requests from an older producer epoch | This chapter, section 3.9 |
| Outbox | Pattern that writes events to a table in the business transaction for later publication | This chapter, section 7 |
| Idempotent consumer | Consumer whose repeated processing of an event has no extra effect | This chapter, section 6 |
| Rebalance | Redistribution of partitions among group members | [Chapter 8](08-consumers-groups-offsets-and-rebalances.md) |

## Anti-patterns to watch out for

- **Random `transactional.id` values.** Generating an ID at each start means the new instance never fences its predecessor, so two instances can write and both appear healthy. Derive the ID from a durable shard or slot identity.
- **Two live instances with the same `transactional.id`.** Each `initTransactions()` fences the other, so both fail repeatedly. Enforce one owner per ID through the deployment, for example one StatefulSet ordinal per shard.
- **Aborting after a commit timeout.** The commit may have succeeded. Aborting can produce an inconsistent view in your application. Retry `commitTransaction()` or close and recover with the same ID.
- **Retrying on `ProducerFencedException`.** The producer is fenced, and every retry fails. Close it and stop the worker.
- **Calling `commitSync()` inside a transactional loop.** The consumer offset would be committed outside the transaction, so the atomic boundary is broken. Let `sendOffsetsToTransaction` commit the offsets.
- **Calling `send().get()` for every record in a transaction.** It serializes the producer and reduces throughput. Commit flushes pending sends, so wait only for the commit.
- **External calls inside the open transaction.** An HTTP call takes unbounded time and holds back the LSO. Call external systems before `beginTransaction()` or use an outbox.
- **Assuming a transaction covers a database write.** The database commits separately. Use an idempotent consumer or an outbox.
- **Running `read_committed` consumers without transactional producers, or the reverse.** Read-committed does not help if the producer is not transactional, and transactional output read as `read_uncommitted` exposes aborted records.
- **Retrying a failed transaction without rewinding the consumer.** The consumer's position is ahead of the aborted output, so the batch is skipped. Rewind to the committed offsets, or recreate the consumer.
- **Setting `transaction.timeout.ms` to the broker maximum.** It hides slow processing and holds back the LSO for as long as the timeout. Fix the processing time instead.
- **Relying on `enable.idempotence` after a silent disable.** A conflicting `acks` or `retries` setting disables idempotence without an error. Set `enable.idempotence=true` explicitly.
- **Treating an idempotent producer as a dedupe for business events.** Two `send()` calls get two sequence ranges. Put a stable event ID in the record and dedupe in the consumer.

## Best practices

- Use the at-least-once pattern with an idempotent consumer for most business topics. Reserve transactions for Kafka-to-Kafka writes where a duplicate would corrupt a derived result.
- Set `enable.idempotence=true` and `acks=all` explicitly in every producer that matters. Explicit settings fail fast.
- Derive `transactional.id` from a stable shard identity, and document the rule that one ID has one live owner.
- Commit transactions on a bounded batch, sized to finish well inside `transaction.timeout.ms`. Measure the commit time and the LSO holdback.
- Use `consumer.groupMetadata()` and `batch.nextOffsets()` for `sendOffsetsToTransaction`. Do not construct group metadata by hand, because the constructors are deprecated.
- Classify exceptions by the table in section 3.11 and implement the three paths: close and exit, retry the commit, or abort and rewind.
- Store a stable business event ID in a record header, and dedupe on it in every consumer that has side effects.
- Make the key table insert the first statement in the database transaction, so that a duplicate does no work.
- Monitor transaction timing, aborts, fencing errors, and the consumer lag of `read_committed` consumers. A rising lag with a steady input rate often points to a hanging transaction.
- This is operational guidance; the broker does not enforce it: keep the transaction-state topic at replication factor 3 with a minimum ISR of 2 on a cluster of at least three brokers.

## Design checklist

- [ ] For each topic, I have written down the guarantee the business needs: at-most-once, at-least-once, or effectively-once within Kafka.
- [ ] Each producer sets `enable.idempotence=true` and `acks=all` explicitly.
- [ ] Each transactional producer has a stable `transactional.id` derived from its shard, and no two live instances share one.
- [ ] Each transactional loop uses `sendOffsetsToTransaction` with `consumer.groupMetadata()` and `nextOffsets()`, and does not commit offsets outside the transaction.
- [ ] The loop classifies `ProducerFencedException`, `OutOfOrderSequenceException`, and `AuthorizationException` as close-and-exit, and retries only the commit on `TimeoutException`.
- [ ] Every abort is followed by a consumer rewind to committed offsets, restricted to partitions still assigned.
- [ ] Consumers that read transactional topics use `read_committed`.
- [ ] Each transaction is sized to finish well inside `transaction.timeout.ms`, and it contains no external calls.
- [ ] Every side effect outside Kafka has an idempotency key, stored in the same database transaction as the effect.
- [ ] Event IDs are in a header, stable across retries, and not derived from offsets.
- [ ] Dashboards show transaction commit time, aborts, fencing errors, and read-committed lag.

## Summary

Delivery guarantees are a property of the whole chain, and each link needs its own mechanism. The idempotent producer removes duplicates caused by its own retries, using a producer ID, an epoch, and sequence numbers that the partition leader checks against a small retained window. Transactions make writes to many partitions and consumer offsets atomic for `read_committed` consumers, using a transaction coordinator, a durable state log, and control batches that mark the outcome. Epochs fence zombie producers, and the exception type tells you whether to abort or to close. Kafka's guarantee stops at its own boundary. For a database, an HTTP call, or an email, use an idempotent consumer with a key table in the same database transaction, or a transactional outbox.

## Where to go next

- [Chapter 7: Java producers](07-java-producers.md) covers the producer's batching and retry settings that this chapter relies on.
- [Chapter 8: Consumers, groups, offsets, and rebalances](08-consumers-groups-offsets-and-rebalances.md) explains commit timing, rebalances, and the consumer side of at-least-once.
- [Chapter 12: Replication, ISR, and the high watermark](12-replication-isr-and-high-watermark.md) explains what an acknowledgement means and when records become visible.
- [Chapter 16: Coordinators and Kafka's internal state](16-coordinators-and-internal-state.md) follows the transaction and group coordinators through failover.
- [Chapter 17: Kafka Streams model](17-kafka-streams-model.md) shows how the same exactly-once guarantee is applied by the Streams runtime.
- [Chapter 32: Financial systems by design](32-financial-systems-by-design.md) applies these patterns to payments and ledgers.
- [Chapter 33: Retail systems by design](33-retail-systems-by-design.md) applies them to orders, inventory, and shipments.
- [Chapter 34: Design patterns playbook](34-design-patterns-playbook.md) collects the outbox and idempotent consumer patterns.
