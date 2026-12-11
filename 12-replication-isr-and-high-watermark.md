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

# 12. Replication, ISR, and the high watermark

A successful producer call is meaningful only in relation to a partition's replica state and acknowledgement policy. Kafka replicates each topic-partition independently: one broker is leader for that partition, and other assigned brokers can follow it. There is no single cluster-wide “replicated” bit.

**What you will learn**

- How partition leaders and follower replicas maintain copies of a log.
- How ISR membership and `acks` determine a producer's success condition.
- What the high watermark does and why it is not the same as a physical-media flush.

## Leaders, followers, and the ISR

The **leader** handles ordinary produce requests for a partition and serves normal consumer fetches. A **follower** fetches batches from that leader and appends them to its local copy. The set of **in-sync replicas (ISR)** is the set Kafka currently considers sufficiently caught up for the partition's replication and acknowledgement rules.

```mermaid
flowchart LR
  P["Producer"] -->|Produce| L["Leader replica"]
  L --> LOG[("Leader log")]
  F1["Follower replica"] -->|Fetch batches| L
  F2["Follower replica"] -->|Fetch batches| L
  L -->|Fetch records| C["Consumer"]
  L -. "replica progress, ISR, epochs" .-> CTRL["Controller metadata"]
```

An assigned replica, an online replica, and an ISR member are not synonyms. A broker can be online but too far behind to be in the ISR; a partition can have assigned replicas that are unavailable. Replica fetch progress, leader epochs, and controller metadata updates coordinate changes in leadership and ISR.

## Log end, high watermark, and read visibility

Each replica has a **log end offset (LEO)**: the next logical offset after its local log end. A follower's LEO can trail the leader's. The **high watermark (HW)** is a replicated visibility boundary used for normal consumer reads and acknowledgement checks. It advances as replica progress permits.

```text
partition offsets →
log start ................ HW ............... leader LEO
                            \
                             LSO for read_committed can be earlier
```

The **last stable offset (LSO)** matters for `read_committed` consumers: an unresolved transaction can prevent later data from being considered stable, even if it is locally appended or replicated. These are broker-side log boundaries. They are not a group's committed offset and are not byte positions on disk.

## What `acks` asks for

The producer's `acks` setting controls what response it waits for:

| Setting | High-level meaning | What it does not mean |
| --- | --- | --- |
| `0` | Do not wait for a normal broker acknowledgement. | The producer cannot confirm that the broker stored the record. |
| `1` | Wait for the leader's acknowledgement. | It does not wait for followers to catch up. |
| `all` / `-1` | Wait according to the current ISR-based acknowledgement condition. | It does not mean every assigned replica has synchronously flushed to physical media. |

For `acks=all`, `min.insync.replicas` is a separate policy gate. If the ISR is below the configured minimum, the broker can reject the write rather than acknowledge it under a weaker replica set. The exact behavior depends on request, partition state, and configuration. Think of `acks` as a producer request and `min.insync.replicas` as a server-side minimum safety condition.

Example: a topic has replication factor three and minimum ISR two. If one follower is unavailable but the leader and one follower remain in ISR, an `acks=all` write can still meet the in-sync replica condition. If only the leader remains in ISR, the minimum ISR policy can reject the write. This improves the loss/availability trade-off but does not make the cluster immune to correlated failures.

## Replication is not physical flush

The broker appends to its local log and tracks replica progress. Data is commonly written through the filesystem and operating-system page cache; topic/broker flush settings control storage flush behavior. A successful replication acknowledgement is not proof of a forced disk `fsync` on each replica.

Durability is a layered design:

1. Choose a replication factor that spans the failure domains you intend to tolerate.
2. Set `min.insync.replicas` to reject writes when too few replicas remain in sync.
3. Use a producer acknowledgement policy consistent with that safety requirement.
4. Monitor ISR shrink, under-replicated partitions, storage health, and leader changes.
5. Test broker, rack, and network failures with the intended topic configuration.
6. Plan for backup, recovery, and disaster-domain failures beyond normal replication.

Replication and backup solve different failure scenarios. Replication protects availability against some broker failures; it does not automatically protect against an authorized deletion, bad application data, or loss of an entire shared failure domain.

## Leader changes and divergent replicas

If a leader fails, Kafka must select a new leader among eligible replicas and publish the change. A **leader epoch** distinguishes leadership generations and helps reason about stale leaders and divergent histories. A stale broker that returns after a leadership change cannot simply overwrite current metadata; it must reconcile with the current leader's log.

Unclean leader election may allow a replica outside the ISR to become leader when no in-sync replica is available, improving availability at the risk of losing records that were not present on that replica. Whether this behavior is enabled is a deliberate data-loss trade-off, not a routine recovery optimization.

## KRaft is not partition replication

KRaft replicates the cluster metadata log among controller voters. The data partition's leader/follower replication is separate. A 3-voter metadata quorum and a replication-factor-3 topic happen to use the number three, but they are not one quorum or one replica set. See [cluster architecture and KRaft](04-architecture-brokers-and-request-path.md).

## Finance and retail implications

For a payment decision, define which response is allowed to be returned to the caller before a payment event is acknowledged. If the payment service reports success only after Kafka acknowledges, still distinguish that from an external clearing or ledger commit. For trading events, the required order is usually scoped (for example per instrument); a partition leader serializes writes for that partition, but not a market-wide order across partitions.

For retail inventory, replication helps keep inventory-change events available, but Kafka is not a distributed stock-locking service. A consumer's lagging inventory projection may be stale; checkout must define how authoritative inventory is checked and how oversell is handled.

## Operational checks

- Inspect ISR membership and under-replicated partitions, not just broker process health.
- Track produce errors and latency by topic/partition, including `NOT_ENOUGH_REPLICAS` and timeout outcomes.
- Ensure replication factor and rack placement match the real failure domains.
- Treat changing `min.insync.replicas`, unclean election, or replica assignment as a safety decision.
- Confirm if an incident is in metadata quorum health, partition leadership, follower replication, storage, or client connectivity.

### Inspect leaders, replicas, and ISR with Admin

`Admin.describeTopics` returns a metadata snapshot, not a durable history of leadership or ISR changes. This Java 11-compatible fragment prints each partition's current leader, assigned replicas, and ISR for the payment event topic:

```java
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartitionInfo;

Properties properties = new Properties();
properties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, "broker-1:9092,broker-2:9092");

try (Admin admin = Admin.create(properties)) {
    Map<String, TopicDescription> descriptions = admin.describeTopics(
        List.of("payment-events")).allTopicNames().get(30, TimeUnit.SECONDS);
    TopicDescription topic = descriptions.get("payment-events");

    for (TopicPartitionInfo partition : topic.partitions()) {
        String leader = partition.leader() == null
            ? "none"
            : Integer.toString(partition.leader().id());
        List<Integer> replicas = partition.replicas().stream()
            .map(Node::id)
            .collect(Collectors.toList());
        List<Integer> inSyncReplicas = partition.isr().stream()
            .map(Node::id)
            .collect(Collectors.toList());

        System.out.printf(
            "partition=%d leader=%s replicas=%s isr=%s%n",
            partition.partition(), leader, replicas, inSyncReplicas);
    }
}
```

The sample assumes the topic exists and the caller is authorized to describe it; secure deployments must also supply the appropriate client security properties. Compare ISR size with the topic's `min.insync.replicas` and the producer's `acks` policy. A healthy snapshot does not prove past writes were durable, that every replica flushed to physical media, or that the ISR will remain unchanged.

```mermaid
sequenceDiagram
  participant P as payment-api producer
  participant L as Partition leader
  participant F as In-sync follower
  participant C as Consumer
  P->>L: Produce with acks=all
  L->>L: Append and track replica progress
  F->>L: Fetch leader batches
  F-->>L: Advance replication progress
  L-->>P: Acknowledge when required ISR condition is met
  L-->>C: Expose records only up to the read boundary
```

## Key terms in this chapter

| Term | Meaning | First deep treatment |
| --- | --- | --- |
| Leader | Replica that serves ordinary writes for a partition. | Chapter 12 |
| Follower | Replica that fetches batches from a partition leader. | Chapter 12 |
| ISR | Replicas currently considered in sync for a partition. | Chapter 12 |
| High watermark | Replication visibility boundary used for committed reads. | Chapter 12 |

## Anti-patterns to watch out for

- Equating `acks=all` with every copy being physically flushed to media. It means the required ISR acknowledgement condition, not synchronous disk fsync on every replica.
- Setting `min.insync.replicas` without matching it to replication factor and producer acknowledgements. Choose values together and test replica loss.
- Treating a controller quorum as a replica set for application records. Verify partition assignment and ISR separately.

## Best practices

- Decide write durability with the combined settings `acks`, replication factor, and `min.insync.replicas`.
- Monitor ISR shrink, under-replicated partitions, and leader changes.
- Test writes during broker loss and confirm the application sees expected failures.

## Design checklist

- [ ] Can the required number of ISR replicas remain available during planned failure?
- [ ] Do producers handle `NotEnoughReplicas` and retriable errors correctly?
- [ ] Are producer acknowledgement and consumer visibility boundaries understood?

## Summary

Replication copies partition logs from a leader to followers. ISR state, producer acknowledgements, and the high watermark define different parts of the durability and visibility story; none is a promise of physical-media flush.

## Where to go next

Continue with [log storage, retention, and compaction](13-log-segments-retention-and-compaction.md) to see how replicated offsets map to local files and retention policy.
