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

# 13. The log: segments, indexes, retention, and compaction

Kafka stores each partition as an append-oriented log. A broker's local storage is organized into segments, with indexes and transaction metadata used to find and interpret records. Consumers read by logical offsets; they do not address disk files directly.

**What you will learn**

- How a partition's append log is stored as segments, indexes, and batches.
- How retention and compaction remove or supersede data under different rules.
- Why local files, logical offsets, and remote storage boundaries are distinct.

## Record batches and segments

The producer groups records into record batches. A batch carries encoding and metadata needed by the protocol and log, and can be compressed. The same batch-oriented representation supports network transfer, storage, and follower replication. The broker can validate, assign offsets, and append batches to the leader log; follower replication uses a different append path from a client write.

A partition log is split into **segments**:

```text
topic-partition directory
  segment base offset 00000000000000000000: data + indexes
  segment base offset 00000000000000100000: data + indexes
  active segment: current append target
```

The base offset identifies the segment's range and contributes to its file naming. A segment's `.log` file contains record batches. Sparse offset and time indexes help locate nearby records; a transaction index helps consumer fetch logic account for aborted transactions. Indexes accelerate lookup; they are not a replacement for the record log.

Important implementation boundaries in this source version include `UnifiedLog` for the unified local/remote log view, `LocalLog` for local segments, and `LogSegment` for operations on a segment. Broker `Partition` coordinates which log is used and under what leadership state.

```mermaid
flowchart LR
  Producer["Producer batches"] --> Active["Active local segment"]
  Active --> Closed["Closed segments and indexes"]
  Closed --> Retain{"Cleanup policy"}
  Retain -->|delete| Expire["Remove eligible segments"]
  Retain -->|compact| Compact["Keep latest keyed state<br/>subject to compaction rules"]
  Closed -->|tiered storage enabled| Remote["Remote copy and metadata"]
  Remote --> LocalRetention["Local copy eligible for reclamation"]
  Active -->|append continues| Active
```

The diagram separates three processes: appends target the active segment, cleanup acts on eligible closed segments, and tiered storage copies eligible segments before local reclamation. These operations are asynchronous and do not create a global per-record expiration clock.

## Logical offsets versus disk positions

An offset is not a physical byte location. An index maps a logical offset toward a file position, then a read scans the necessary records. Compaction can remove older records for a key while preserving offsets of surviving records. Transaction markers and aborted transactional records also use offsets even if a `read_committed` consumer does not return them. As a result:

- The offsets visible to an application need not be consecutive.
- Retained records are not renumbered when early data expires.
- A consumer can ask for an offset whose record is no longer present.
- The log start offset can move forward as old segments become eligible for removal.

When a consumer starts before the retained beginning, its `auto.offset.reset` behavior and application recovery policy matter; see [consumer groups and offsets](08-consumers-groups-offsets-and-rebalances.md).

## Retention: remove old history by policy

The `delete` cleanup policy removes eligible log segments according to retention settings such as age, size, and time/segment eligibility. Retention is a storage lifecycle, not an acknowledgement from consumer groups. Kafka does not retain every record until every consumer group has read it.

Design retention from the recovery and replay requirement:

- How long can a consumer outage last before it must use another recovery route?
- How far back must a fraud model or recommendation system be able to rebuild?
- What audit or regulatory retention applies, and in which authoritative system?
- What is the expected daily data volume and peak segment footprint?
- Is the topic data encrypted and access-controlled for its full lifecycle?

Retention settings do not guarantee that data remains available forever; disk capacity, tiering, deletion, and administrative actions matter. Conversely, long retention increases storage, replication, backup, and data-governance obligations.

## Compaction: preserve keyed state

The `compact` cleanup policy lets Kafka clean older records for the same key while retaining the latest known value for that key, subject to compaction rules and timing. It is useful for a changelog such as `inventory-levels` where each `sku|warehouseId` key represents the latest state.

```text
inventory-levels, key=sku-84|warehouse-12:
  offset 10 -> quantity 8
  offset 31 -> quantity 6
  offset 56 -> quantity 0

Later compacted view may retain the newest value per key;
the key's historical changes are not a permanent event ledger.
```

A **tombstone** is commonly a record with a key and null value, used to signal deletion of that key from a compacted view. Tombstones have their own retention behavior; downstream consumers need enough time to observe them. An empty byte value is not a tombstone. Compaction is asynchronous, so it is not an immediate point-in-time database query.

Do not use compaction alone when an audit requires every historical change forever. A common design uses separate topics: immutable events for the timeline and a compacted changelog for current state. A topic can also combine cleanup policies where supported by configuration, but the resulting retention semantics must be understood explicitly.

### Java example: compacted inventory state and tombstone

Create `inventory-levels` as a compacted topic (this example uses 12 partitions and replication factor 3, so the cluster needs at least three eligible brokers). In production, use the platform's topic-provisioning process and security settings rather than granting an application broad topic-creation privileges.

```java
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.serialization.StringSerializer;

public class InventoryStateExample {
    public static void main(String[] args) throws Exception {
        Properties adminProperties = new Properties();
        adminProperties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
            "broker-1:9092,broker-2:9092,broker-3:9092");

        NewTopic inventoryLevels = new NewTopic("inventory-levels", 12, (short) 3)
            .configs(Map.of(
                TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_COMPACT,
                TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, "2"));

        try (Admin admin = Admin.create(adminProperties)) {
            admin.createTopics(List.of(inventoryLevels)).all().get(30, TimeUnit.SECONDS);
        }

        Properties producerProperties = new Properties();
        producerProperties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
            "broker-1:9092,broker-2:9092,broker-3:9092");
        producerProperties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
            StringSerializer.class.getName());
        producerProperties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
            StringSerializer.class.getName());
        producerProperties.put(ProducerConfig.ACKS_CONFIG, "all");
        producerProperties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);

        String key = "sku-84|warehouse-12";
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(producerProperties)) {
            producer.send(new ProducerRecord<>("inventory-levels", key, "onHand=7"))
                .get(30, TimeUnit.SECONDS);

            // A null value for this key is a tombstone; it is not the text "null".
            ProducerRecord<String, String> delete =
                new ProducerRecord<>("inventory-levels", key, (String) null);
            producer.send(delete).get(30, TimeUnit.SECONDS);
        }
    }
}
```

The sample's topic-creation call is intended for initial provisioning; it fails if the topic already exists. The key encoding must be canonical and stable. The value in a compacted state topic should describe the latest absolute state, not just a delta such as “subtract two.” Keep stock movements in `inventory-movements` if a complete timeline is needed.

Compaction is asynchronous. A consumer may read both the old value and the tombstone before cleanup runs; after compaction, the older value may disappear while the tombstone remains for its configured retention interval. Do not interpret the tombstone send acknowledgement as proof that all readers have observed deletion or that cleanup has completed.

## Time, timestamps, and event ordering

Record timestamps can represent producer-side create time or broker append time according to topic policy. Event time is the time the business fact occurred; it may differ from when the producer sent it, when the broker appended it, and when a consumer processed it.

Stream-processing windows and late-arriving events require an explicit event-time policy. A timestamp is not an ordering guarantee: records in one partition are ordered by append position, not sorted by timestamp. Use [Kafka Streams](17-kafka-streams-model.md) for event-time windows and late-record behavior.

## Tiered storage

With tiered storage enabled and configured, older log segments can be moved to remote storage while the broker provides a unified view across local and remote ranges. The active segment remains local for new appends. Not every fetch is necessarily served remotely: reads in local ranges still use local storage, and remote reads follow their own implementation path.

Tiering can change local disk capacity planning, remote object-store requirements, fetch latency, and recovery operations. It does not change the logical partition-offset model or replace replication of the active log. Validate the supported storage manager, topic policy, and operational procedures for the exact deployment.

## Storage design for the two domains

| Data purpose | Likely policy question |
| --- | --- |
| Payment event history | How long is replay/audit needed? Is Kafka the source of truth or a transport stream? |
| Fraud features | Can the feature view be rebuilt from retained events or a compacted changelog? |
| Trading market feed | How much high-volume history is needed locally, and what ordering contract is per partition? |
| Retail order lifecycle | How long should consumers recover from outages before replay requires archive/backfill? |
| Current inventory by store and SKU | Is a compacted current-state topic appropriate, and how are tombstones handled? |
| Recommendations model inputs | What retention is required to retrain or reconstruct state? |

## Common storage mistakes

- Treating a partition log as one permanently growing file.
- Treating offset indexes as a record-by-record database index.
- Assuming retention waits for consumers to catch up.
- Treating compaction as immediate deletion or a complete event history.
- Confusing null, empty bytes, and textual `"null"`.
- Assuming every offset corresponds to an application record returned by every isolation mode.
- Assuming tiered storage means brokers no longer need local disk.
- Assuming a successful `acks=all` write is a physical-media flush on every replica.

```mermaid
flowchart LR
  Producer["Producer batches records"] --> Append["Leader appends batch at offsets"]
  Append --> Active["Active segment"]
  Active --> Roll["Segment becomes inactive"]
  Roll --> Policy{"Cleanup policy"}
  Policy -->|delete| Retain["Remove expired segments"]
  Policy -->|compact| Compact["Retain latest keyed state and tombstones"]
  Compact --> Read["Consumers still read by logical offset"]
```

## Key terms in this chapter

| Term | Meaning | First deep treatment |
| --- | --- | --- |
| Segment | A file set containing a contiguous portion of a partition log. | Chapter 13 |
| Index | Auxiliary structure used to locate offsets or timestamps efficiently. | Chapter 13 |
| Retention | Policy that removes log data by time or size. | Chapter 13 |
| Compaction | Background cleanup that preserves latest keyed state under configured rules. | Chapter 13 |
| Tombstone | A keyed record with a null value that marks deletion in a compacted topic. | Chapter 13 |

## Anti-patterns to watch out for

- Treating retention as a per-record exact deletion deadline. Kafka removes eligible segments asynchronously and segment boundaries matter.
- Using compaction as an event archive. It preserves keyed state, not every historical value forever.
- Assuming a compacted topic immediately loses older values or tombstones. Cleanup runs asynchronously and depends on policy.

## Best practices

- Use delete retention for event history and compaction for reconstructing latest keyed state.
- Keep event IDs and timestamps in values when business replay and audit need them.
- Size partitions, segments, and retention against both storage capacity and recovery objectives.

## Design checklist

- [ ] Is the topic's cleanup policy aligned with replay versus latest-state needs?
- [ ] Are `retention.ms`, `retention.bytes`, and local/remote retention interactions understood?
- [ ] Can consumers tolerate compaction and tombstone timing?
- [ ] Is storage capacity measured per partition and replica?

## Summary

Kafka's partition log is an append-oriented sequence split across segments and supported by indexes. Delete retention removes eligible history; compaction converges keyed state. These policies are not interchangeable and neither provides an exact per-record erasure clock.

## Where to go next

Next, follow how consumers use offsets and partitions to coordinate work in [chapter 8](08-consumers-groups-offsets-and-rebalances.md).
