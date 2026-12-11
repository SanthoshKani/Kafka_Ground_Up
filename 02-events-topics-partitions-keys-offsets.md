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

# 2. Events, topics, partitions, keys, and offsets

Kafka's fundamental data structure is not a queue of Java objects. It is a sequence of record batches stored in partition logs. Producers and consumers work with application types; serializers and deserializers convert those types to and from bytes at the client boundary. The broker routes and stores the bytes with record metadata, but does not infer a business schema from a generic Java type.

**What you will learn**

- How application events become serialized Kafka records.
- How a topic is split into partition logs and why a key controls placement.
- Why offsets are partition-local positions rather than global sequence numbers.

## An event becomes a record

For a payment, the application might begin with a value like:

```json
{
  "schemaVersion": 2,
  "eventId": "evt-93d2",
  "paymentId": "pay-481",
  "type": "PaymentAuthorized",
  "amountMinor": 12450,
  "currency": "USD",
  "occurredAt": "2026-04-18T14:03:21Z"
}
```

That JSON document is an example of an application payload, not a Kafka protocol requirement. The producer's configured serializer turns the key and value into bytes. Kafka's logical record can carry a key, a value, a timestamp, and headers. A record is placed inside a record batch, which is the more important encoded unit for network transfer, storage, compression, and replication.

```mermaid
flowchart LR
  OBJ["Payment event object"] --> SER["Serializer / data contract"]
  SER --> BYTES["Key bytes + value bytes"]
  BYTES --> PART["Partition choice"]
  PART --> BATCH["Encoded record batch"]
  BATCH --> LOG[("Partition log")]
  LOG --> DESER["Consumer deserializer"]
  DESER --> APP["Consumer application"]
```

The contract between producers and consumers includes key encoding, value encoding, schema/version evolution, null handling, and header meaning. A consumer that reads a retained event months later must still understand the older representation. A schema registry is an optional companion system, not an automatic feature of the Kafka broker. See the [Java producer chapter](07-java-producers.md) and [financial design chapter](32-financial-systems-by-design.md) for examples.

## Topic: a named stream of records

A **topic** is a named logical stream. It provides a place to publish records and a set of configuration policies, but it is not one file or one globally ordered sequence. The topic consists of partitions, each with its own log, replicas, and offset space.

Choose a topic boundary around a coherent event contract, retention policy, ownership, and access-control boundary. `payment-events` and `customer-activity` are different topics because they represent different facts and audiences. Do not create a topic for every event instance, nor put unrelated high-volume domains into one topic merely to reduce topic count.

Topics can be configured for time/size-based deletion, key-based compaction, or a combination of policies. A topic's event schema and cleanup policy should agree: an immutable event history usually needs time/size retention, while a keyed current-state changelog may use compaction. These policies are explained in [log storage and retention](13-log-segments-retention-and-compaction.md).

## Partition: local order and scalable work

A **partition** is an ordered, append-oriented log shard. For a topic with three partitions, a simplified view is:

```text
payment-events-0: offset 0 -> offset 1 -> offset 2 -> ...
payment-events-1: offset 0 -> offset 1 -> offset 2 -> ...
payment-events-2: offset 0 -> offset 1 -> offset 2 -> ...
```

Kafka preserves the order of records as they are written to a particular partition and read in that partition. It does not define a total order across partitions. A payment lifecycle whose records must be processed sequentially should be partitioned so all relevant records reach the same partition. A market-data system requiring strict order across every instrument would need one partition (or an application-defined sequencing mechanism), which places a ceiling on parallelism and throughput.

Partitions are also the normal unit of replication and group assignment. More partitions can provide more parallel tasks, but do not automatically make a workload faster: broker capacity, key skew, downstream systems, and consumer count matter. Existing records are not redistributed when the partition count increases.

## Key: identity and placement policy

A **key** is optional application data associated with a record. In the common Java producer path, the key is serialized before the built-in keyed partition choice. With stable key bytes, partitioner behavior, and partition count, the same key is routed consistently. This supports local ordering for events about one entity.

The right key is determined by the invariant:

| Requirement | Candidate key |
| --- | --- |
| Keep a payment's state changes together | `paymentId` |
| Keep an account's risk events together | `accountId` |
| Process a trading instrument's updates in its local sequence | `instrumentId` |
| Keep inventory updates for one stock position together | `sku|warehouseId` |
| Process one order lifecycle together | `orderId` |

Key choice is a system design decision. A popular account or a heavily traded instrument can become a **hot key**, loading one partition more than others. Adding partitions may change the key-to-partition mapping and break the old/new continuity of per-key ordering. Key serializer changes can also change the bytes and therefore placement. Explicit partitioning and custom partitioners alter the default behavior and make the application responsible for placement.

Do not use a random key when related events need ordered processing. Conversely, do not key all payment traffic by a single constant; that serializes the whole stream onto one partition.

## Offset: a position within one partition

An **offset** is a logical position assigned within a partition log. It identifies where a record batch's records sit in that partition's history. Offset `42` in `payment-events-0` is unrelated to offset `42` in `payment-events-1`; there is no one global Kafka offset.

Offsets are not byte offsets, timestamps, sequence numbers across the cluster, or guarantees that every number corresponds to an application record returned by a consumer. Compaction, control records, aborted transactional data, and retention can make visible records sparse. A consumer can observe offset gaps and still advance correctly.

Offsets matter in several different contexts:

- A record's offset is its position in one partition.
- A consumer's **position** is the next offset it expects to return for that partition.
- A group's **committed offset** is a saved restart position for a topic-partition, typically the next offset to consume.
- The log start and end offsets describe boundaries in the stored log; neither is the same as a consumer's committed offset.
- The high watermark and last stable offset are broker visibility boundaries, not consumer group commits.

These are distinct concepts, even when all are represented as numbers. Chapter [8](08-consumers-groups-offsets-and-rebalances.md) follows positions and commits; chapter [12](12-replication-isr-and-high-watermark.md) explains replication boundaries.

## Broker and cluster

A **broker** is a Kafka server process that accepts client protocol requests and hosts replicas of partitions. A cluster is a set of Kafka nodes that share cluster identity and metadata. A partition leader is one replica on one broker; other assigned replicas follow it.

Clients bootstrap through one or more broker addresses to discover cluster metadata, then route requests to the broker that currently leads the target partition. Bootstrap addresses are starting points, not permanent partition destinations. Broker roles and metadata discovery are covered in [cluster architecture and KRaft](04-architecture-brokers-and-request-path.md).

## Event contract: facts, identity, and time

Give each event a stable business identity (`eventId`) where duplicate detection or audit needs it. Keep entity identity in the key when it defines ordering or state placement. Separate event time (when the business fact occurred) from broker append time and consumer processing time; they answer different questions.

Treat null carefully. A null value is distinct from an empty byte array and from the text `"null"`. On a compacted topic, a keyed null value is commonly a tombstone requesting removal of the key's current value. It is not a generic delete command for every topic. A missing key also has different partitioning behavior than a key whose bytes happen to encode an empty string.

Good event contracts:

1. Name the business fact and its producer.
2. Specify key bytes and why that key defines locality.
3. Version the value schema and document compatibility expectations.
4. Define timestamps, nullability, units, and currency explicitly.
5. Decide how downstream systems detect duplicate event identities.
6. Avoid secrets and unnecessary personal/financial data in payloads and headers.

## Terms to keep separate

| Do not conflate | Difference |
| --- | --- |
| Event and command | One records a fact; the other requests an action. |
| Topic and partition | A topic is a named collection; a partition is one ordered log shard. |
| Offset and event ID | Offset locates a record in one partition; event ID is application-defined identity. |
| Offset and byte position | Offsets are logical positions; indexes translate logical offsets toward physical files. |
| Key and value | Key commonly controls partitioning/state identity; value carries the event payload. |
| Broker and controller | A broker serves data and hosts replicas; a KRaft controller manages cluster metadata. |
| Record and batch | A record is logical event data; a batch groups records for protocol/storage efficiency. |

```mermaid
sequenceDiagram
  participant API as payment-api
  participant P as Producer
  participant T as payment-events
  participant C as fraud-scorer
  API->>P: PaymentAuthorized(paymentId, accountId)
  P->>P: Serialize key and value
  P->>T: Append to one partition
  T-->>C: Fetch record at partition offset
  Note over T,C: Each consumer group tracks its own next position
```

### Java: make the key and value boundary explicit

For a payment lifecycle event, key by `paymentId` so records for one payment are routed consistently under a stable serializer. This short example shows the client record shape; the producer lifecycle and error handling are covered in [Java producers](07-java-producers.md).

```java
import org.apache.kafka.clients.producer.ProducerRecord;

record PaymentAuthorized(String paymentId, String accountId, long amountCents,
                         String currency) {}

final class PaymentRecordFactory {
    ProducerRecord<String, PaymentAuthorized> create(PaymentAuthorized event) {
        return new ProducerRecord<>("payment-events", event.paymentId(), event);
    }
}
```

The value's Java type is not sent as a schema by Kafka. A configured serializer must encode it, and every consumer needs a compatible deserializer. The partition is selected using serialized key bytes, so changing key encoding can change placement.

## Key terms in this chapter

| Term | Meaning | First deep treatment |
| --- | --- | --- |
| Record | A key, value, headers, timestamp, and offset-bearing entry in a partition log. | Chapter 2 |
| Topic | A named collection of partition logs. | Chapter 2 |
| Partition | An ordered log that can be stored and replicated independently. | Chapter 2 |
| Key | Optional serialized bytes used for placement and application identity. | Chapter 2 |
| Offset | A logical position within one partition. | Chapter 2 |

## Anti-patterns to watch out for

- Assuming an offset is global across the topic. Track the pair `(topic, partition, offset)` when identifying a record.
- Choosing a mutable or high-skew key without considering ordering and throughput. Model the entity whose order matters and measure skew.
- Treating a Java object as the broker's schema. Serialize explicit bytes and evolve a documented event contract.

## Best practices

- Choose a key based on the invariant that needs per-entity order, such as `paymentId` or `sku|warehouseId`.
- Keep key serialization stable across producer versions when partition continuity matters.
- Distinguish event time, record timestamp, append time, and offset in application logic.

## Design checklist

- [ ] Is the topic split into enough partitions for required concurrency?
- [ ] Does the key match the ordering boundary?
- [ ] Can consumers identify and decode the event version?
- [ ] Are offsets always interpreted with their partition?

## Summary

Kafka stores serialized records in partition logs. Topics organize those logs, keys influence record placement, and offsets identify positions only within one partition. Those distinctions are the basis for ordering, scaling, and replay.

## Where to go next

Continue with [cluster architecture](04-architecture-brokers-and-request-path.md), or jump to the [glossary](appendix-b-glossary.md) for related terms such as leader epoch, ISR, LEO, HW, LSO, and tombstone.
