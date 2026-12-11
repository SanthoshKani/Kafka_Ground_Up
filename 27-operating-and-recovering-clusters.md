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

# 27. Operating and recovering clusters

Operating Kafka means managing both the cluster and the applications that depend on it. A broker can be healthy while a fraud decision is delayed, and an application can report success while a consumer has committed progress too early. Recovery starts by identifying the failing boundary and preserving the business invariant—not by changing partitions, timeouts, retries, or replica count blindly.

**What you will learn**

- How to diagnose a Kafka incident by boundary rather than by symptom.
- How to protect committed offsets, replication state, and business side effects during recovery.
- How to apply one bounded operational change and verify its result.

## A safe operational loop

```mermaid
flowchart TD
  Alert["Business or platform signal"] --> Scope["Locate boundary: client, broker, partition, coordinator, framework, destination"]
  Scope --> Observe["Read current state and recent change history"]
  Observe --> Hypothesis["State a testable root-cause hypothesis"]
  Hypothesis --> Plan["Bound blast radius, success criteria, and rollback"]
  Plan --> Apply["Make one controlled change"]
  Apply --> Verify["Re-describe state and verify data/business correctness"]
  Verify -->|Not recovered| Observe
  Verify -->|Recovered| Record["Record evidence and update runbook"]
```

For an incident involving payments, record the affected topic-partitions, consumer group, event IDs, and external decision system before attempting a replay. For retail inventory, preserve the authoritative stock source and compare source changes with the derived projection. A record-count lag metric alone cannot prove that replay is safe or that customer-visible state is correct.

## Identify which state is unhealthy

| Signal | First distinguish | Useful next observation |
| --- | --- | --- |
| Producer errors or timeouts | Metadata, authentication, authorization, buffer pressure, broker throttling, unavailable leader, or insufficient ISR | Producer error category and latency; partition leader and ISR; recent config/ACL changes |
| Consumer lag growth | Input rate, processing rate, hot partition, long callbacks, rebalance loop, fetch delay, or downstream outage | Per-partition lag and age; assignment; poll cadence; commit progress; downstream latency |
| Under-replicated partition | Broker unavailable, follower slow, disk/network pressure, or assignment issue | Leader/follower state, ISR changes, broker disk/network health |
| No partition leader | Controller/metadata issue, all eligible replicas unavailable, or replica recovery | Partition replica state, controller/quorum health, feature/election policy |
| Connect task failure | Plugin/configuration issue, external endpoint, conversion, task error, or offset/commit boundary | Worker and task status, source/sink offsets, connector logs, external-system health |
| Streams processing stall | Thread/task failure, rebalance, state restore, local storage, or downstream flow | Application state, task assignment, restore/commit time, changelog and input progress |
| Cross-cluster replication delay | Source flow disabled, connector/task health, link outage, throughput, or filters | Source and target topic progress, connector status, checkpoint/offset translation state |
| Old data unavailable | Retention, compaction, local/remote tier, or requested offset | Log start/end boundaries, topic policy, completed remote copies, consumer isolation |

Correlate data-plane and control-plane signals. KRaft metadata quorum health affects cluster metadata changes and leadership decisions; it is not the replication path for ordinary partition records. Partition replication, consumer group coordination, and transaction coordination are separate mechanisms with different state and failure modes.

## Replication health and the durability boundary

For a partition, inspect the leader, assigned replicas, ISR, and relevant minimum-ISR policy. A broker being online does not mean every replica on it is caught up. With a producer using `acks=all`, the acknowledgement condition depends on the current in-sync replica set and topic/broker durability policy. The high watermark is a partition visibility boundary; it is not a consumer-group commit.

Eligible Leader Replicas can improve leader availability in defined cases after the ISR becomes empty, but do not relax `min.insync.replicas` or make an out-of-sync replica a safe write quorum. ELR must be enabled at the cluster's feature level, and the behavior is release-specific. Do not turn on unclean leader election as a generic “fix”: choosing a replica outside the safe in-sync set may lose acknowledged data. See [replication and durability](12-replication-isr-and-high-watermark.md).

## Consumer recovery, replay, and side effects

Before resetting offsets or seeking a consumer:

1. Identify the exact group, topic, and partitions, and export/record current committed offsets.
2. Determine whether the needed offsets are still within the retained log range.
3. Confirm that the destination effect is idempotent or has a deduplication/reconciliation plan.
4. Choose the recovery point with the business owner; a reset can replay effects or skip work.
5. Apply the operation in a controlled environment and verify both Kafka progress and destination state.

Consumer position, committed group offsets, high watermark, last stable offset, and log start/end offsets are different values. `read_committed` consumers also hide aborted transactional records and stop at the last stable offset. A consumer offset reset cannot restore data already removed by retention. See [chapter 8](08-consumers-groups-offsets-and-rebalances.md) and [transactions](15-delivery-guarantees-idempotence-and-transactions.md).

## Planned maintenance and change safety

For topic, replica, or broker maintenance, describe the affected resources first. Check replication health and capacity to move data before reassigning replicas or removing a broker. A preferred leader election changes the leader but does not move replica data; a reassignment changes replica placement and can consume substantial network and disk I/O. Graceful broker shutdown can move leadership when a safe in-sync replica is available, but it does not by itself evacuate every follower replica.

Increasing a topic's partition count is not reversible by decreasing it. It may change a keyed producer's partition mapping and ordering for future records. Topic deletion is asynchronous and destructive; an offset reset, record deletion, unclean election, feature update, or quorum membership change also deserves an explicit change plan and verification.

The operator should make the desired outcome measurable:

| Change | Verify after the change |
| --- | --- |
| Create topic | Partition/replica count, configs, leaders, ACLs, application produce/fetch |
| Alter configuration | Effective value and source, affected runtime behavior, errors/throttle/latency |
| Reassign replicas | Target assignment, ISR recovery, replication load, leader balance |
| Reset group offsets | Exact committed offsets and resulting replay; downstream deduplication/reconciliation |
| Upgrade binaries/features | Supported node versions, finalized feature/metadata levels, client/plugin compatibility |
| Change tiered-storage policy | Segment-copy completion, local/remote availability, retention and fetch behavior |

## Cross-cluster replication and disaster recovery

Replication between brokers in one cluster provides partition redundancy. MirrorMaker 2 uses Kafka Connect-based flows to copy records between independent clusters. It can also emit checkpoints that translate consumer offsets; it does not switch application traffic, guarantee identical offset numbers, or make external side effects exactly once.

```mermaid
flowchart LR
  subgraph Primary["Primary cluster"]
    WP["Payment/order producers"] --> WT[("order-events and payment-events")]
    WG["Consumer group offsets"]
  end
  subgraph Replication["MirrorMaker 2"]
    Source["Source connector"]
    Sync["Offset-sync mappings"]
    Checkpoint["Checkpoint connector"]
  end
  subgraph Recovery["Recovery cluster"]
    RT[("Replicated topics")]
    CP[("Checkpoint topics")]
    RG["Translated target group offsets"]
    RC["Standby consumers"]
    RT --> RC
    RG --> RC
  end
  WT --> Source --> RT
  Source --> Sync --> Checkpoint
  WG --> Checkpoint --> CP
  Checkpoint -. "optional controlled offset sync" .-> RG
  Operator["Recovery controller"] -->|"validate and authorize cutover"| RC
```

Plan which topics and groups are replicated, target naming policy, ACL/config synchronization, replication lag objective, offset translation, and how the application is fenced during cutover. Keep target consumers inactive while translating group offsets, inspect the target state, then let the deployment owner decide when to start them. Bidirectional replication needs explicit conflict ownership and loop prevention; mirroring records alone does not reconcile concurrent writes.

A representative flow uses separate source/target clusters:

```properties
clusters = primary, recovery
primary.bootstrap.servers = primary-1:9092,primary-2:9092
recovery.bootstrap.servers = recovery-1:9092,recovery-2:9092

primary->recovery.enabled = true
primary->recovery.topics = orders, payment-events
primary->recovery.groups = order-fulfillment, fraud-risk
primary->recovery.sync.group.offsets.enabled = true
```

These settings illustrate a directional flow, not a complete production configuration. Offset synchronization is a separate behavior and only applies under its group-activity and checkpoint rules. Validate names, filters, security, replication health, and the exact installed release before relying on a recovery cluster. Keep a tested application-level failover runbook.

## Tiered storage: separate local retention from overall retention

Tiered storage moves eligible closed log segments through a configured remote-storage provider. The active log remains the write path. A segment is not remotely readable until its copy and metadata publication complete. Local retention can reclaim a local copy only after the configured lifecycle allows it; overall topic retention still bounds the data across tiers.

Do not treat tiered storage as broker replication, a backup, or an instant archive. It adds provider availability, remote metadata, copy lag, remote read latency, and cleanup dependencies. Kafka provides extension contracts, but a production remote-storage provider must be selected and operated separately. A remote fetch error, missing segment, and normal local-retention deletion need different recovery actions.

## Upgrade and rollback discipline

Compatibility can involve broker binaries, controller binaries, metadata version, cluster feature levels, protocol API versions, Connect/Streams plugins, and application event schemas. The Kafka 4.4 documentation line is KRaft-only; a ZooKeeper cluster must complete the supported migration before reaching that release. A rolling binary upgrade is not the same as finalizing features or metadata.

Before an upgrade, capture the actual current/target releases, metadata and feature levels, plugin versions, client compatibility, configuration changes, and rollback limits. Follow the target release's procedure in order, and do not assume that downgrading binaries will reverse metadata changes. In Kafka, some metadata downgrades are not supported after new-format records have been written.

## Recovery anti-patterns

- Adding partitions because lag is high without measuring processing capacity and key skew.
- Raising timeouts/retries to hide a blocked dependency or invalid destination.
- Resetting offsets before proving the external effect is replay-safe.
- Enabling unclean election to restore availability without accepting the data-loss risk.
- Treating a MirrorMaker checkpoint as an automatic cluster failover.
- Assuming successful segment upload means remote storage is a complete backup.
- Applying a feature level because binaries support it without checking metadata prerequisites.
- Retrying an uncertain Admin mutation without describing actual state first.

## Key terms in this chapter

| Term | Meaning | First deep treatment |
| --- | --- | --- |
| Recovery | Restoring safe service after a failure while preserving data and business invariants. | Chapter 27 |
| Replay | Re-reading retained records from a chosen position. | Chapter 27 |
| Ambiguous outcome | A timeout where the caller cannot know whether an operation completed. | Chapter 27 |
| Reconciliation | Comparing Kafka-derived effects with the business system of record. | Chapter 32 |

## Anti-patterns to watch out for

- Resetting offsets before identifying the affected group and business consequences. Capture current positions and coordinate replay.
- Repeating an ambiguous Admin mutation without describing actual state. The original request may already have succeeded.
- Increasing replicas or partitions as an unmeasured response to lag. Find whether the bottleneck is processing, downstream work, or an unhealthy partition.

## Best practices

- Preserve evidence and record current metadata, offsets, ISR, and recent changes before intervention.
- Make one controlled change at a time with success criteria and rollback conditions.
- Verify record processing and business effects, not only broker availability.

## Design checklist

- [ ] Is the unhealthy boundary identified and supported by evidence?
- [ ] Could the action cause data loss, duplicate side effects, or metadata irreversibility?
- [ ] Is replay bounded and downstream processing idempotent?
- [ ] Does the runbook include explicit post-change verification?

## Summary

Safe operations start from the failing boundary and the business invariant. Preserve state, use bounded interventions, and verify both Kafka progress and external effects before declaring recovery.

## Where to go next

For operational commands and Java Admin workflows, see [chapter 22](22-admin-api-and-cluster-operations.md). For system signals, sizing, and controlled tuning, see [chapter 30](30-monitoring-metrics-and-alerting.md).
