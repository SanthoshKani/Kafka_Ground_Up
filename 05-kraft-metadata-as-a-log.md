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

# 5. KRaft: metadata as a log

When a payment topic gains a partition or a broker fails, clients and brokers need one consistent answer to questions such as “who leads partition 3?” and “which brokers are replicas?” Kafka stores this cluster metadata in KRaft, its built-in consensus system. A KRaft controller quorum is not the same as the replicas of `payment-events`: the quorum commits cluster metadata, while each topic partition replicates application records among brokers.

KRaft replaces the separate ZooKeeper coordination service with a replicated metadata log. Controllers agree on an ordered sequence of metadata changes; brokers observe and apply that sequence. The design makes controller failover a replay of committed metadata rather than a reconstruction from a separate service.

**What you will learn**

- How controller voters, the active controller, brokers, and observers differ.
- What the metadata log contains and how its snapshots bound replay.
- How brokers register and receive metadata changes.
- Which KRaft health signals matter to payment and inventory workloads.

## Metadata is a control-plane event stream

The `__cluster_metadata` log stores changes to topics, partitions, replicas, broker registrations, configurations, and feature levels. Metadata records are typed protocol records, not user records, and are applied in log order. The controller's `QuorumController` processes requests and writes metadata records; brokers load committed changes and publish the resulting image to their request and data paths.

The log's ordering is useful: every controller voter that applies the same committed records reaches the same metadata state. Snapshots capture a materialized image at an offset so a restarted node does not need to replay the entire history. Snapshots do not replace the log as the authority for new changes.

```mermaid
flowchart LR
  A[Admin request: create inventory-levels] --> C[Active controller]
  C -->|append metadata record| L[(Metadata log)]
  L -->|Raft replication and commit| Q[Controller voters]
  L -->|metadata updates| B1[Broker 1]
  L -->|metadata updates| B2[Broker 2]
  B1 --> R[Partition leaders and request routing]
```

## Voters, observers, and leader changes

Controller nodes with the controller role vote in the Raft quorum. A majority is required to commit metadata. A broker can be an observer of the metadata log without being a controller voter. Combined nodes run broker and controller roles in one process; dedicated controller nodes isolate metadata duties from record-serving duties.

The active controller is the leader for the metadata quorum. If it fails, the remaining voters elect another leader when a majority is available. If a majority is unavailable, the cluster cannot commit metadata changes; existing broker data may still be present, but operations that require new authoritative metadata cannot safely proceed. Do not equate this with a loss of partition data.

```mermaid
sequenceDiagram
  participant A as AdminClient
  participant C as Controller leader
  participant V as Controller voters
  participant B as Brokers
  A->>C: CreateTopics(payment-events)
  C->>V: Append topic and partition records
  V-->>C: Quorum commits record
  C-->>A: Operation result
  C->>B: Publish committed metadata delta
  B->>B: Update metadata image and partition state
```

## Registration, fencing, and feature levels

On startup, a broker registers with the controller and maintains a broker epoch and heartbeat state. The controller uses these generations to distinguish a current process from an obsolete incarnation. A fenced broker must not continue acting as a valid member after the controller has advanced the registration state.

Metadata versions and feature levels describe which protocol and metadata capabilities a cluster may use. A rolling upgrade must respect the supported version range of the running nodes. Feature finalization is an operational boundary: enabling a newer feature can make rollback to an older binary unsafe. Inspect feature state before finalizing a feature or downgrading.

KRaft configuration is role-aware. `process.roles` selects broker, controller, or combined roles; `node.id` identifies the process; `controller.listener.names` identifies controller communication listeners. Static voter configuration and dynamic quorum membership are version- and configuration-dependent; use the mode supported by the deployment rather than copying an old sample.

## Inspect the quorum from Java

This compact Admin example inspects quorum metadata without confusing controller health with partition replica health. It reports the quorum result for the finance cluster; `payment-events` partition health still requires topic-level inspection.

```java
import java.util.Properties;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;

public final class QuorumInspection {
    public static void main(String[] args) throws Exception {
        Properties properties = new Properties();
        properties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");

        try (Admin admin = Admin.create(properties)) {
            var quorum = admin.describeMetadataQuorum().quorumInfo().get();
            System.out.println("Leader id: " + quorum.leaderId());
            System.out.println("Voters: " + quorum.voters().size());
        }
    }
}
```

`describeMetadataQuorum` is an asynchronous Admin operation; `.get()` is appropriate in a small command-line inspection tool, not on a request-processing thread. The same check is useful before a retail flash sale, but it does not prove that `inventory-movements` has healthy leaders or enough in-sync replicas.

## Failure boundaries

| Condition | What changes | What does not follow automatically |
| --- | --- | --- |
| Controller leader fails, majority remains | A new leader can be elected and metadata changes can resume | Partition data is not re-replicated by the controller quorum |
| Quorum loses majority | New metadata commits stop | Existing partition leaders do not necessarily disappear immediately |
| Broker is fenced | Controller rejects the stale broker incarnation | The broker must not be manually forced back into service |
| Metadata snapshot is loaded | Replay starts from a snapshot boundary | A snapshot is not a user-topic backup |

Never edit `__cluster_metadata` or its storage files by hand. Use supported Admin APIs and quorum tooling. A controller quorum is itself a critical replicated system; keep its voters independently observable and protect their storage and network paths.

## Key terms in this chapter

| Term | Meaning | First deep treatment |
| --- | --- | --- |
| KRaft | Kafka's Raft-based consensus and metadata management system. | Chapter 5 |
| Controller quorum | The set of voters that commits metadata log entries. | Chapter 5 |
| Metadata log | The ordered log of cluster metadata records. | Chapter 5 |
| Snapshot | A materialized metadata image used to shorten log replay. | Chapter 5 |
| Broker epoch | A generation used to fence obsolete broker registrations. | Chapter 5 |
| Feature level | A cluster-wide capability boundary used during upgrades. | Chapter 27 |

## Anti-patterns to watch out for

- Treating controller voters as replicas of application partitions. These are separate replication domains; inspect topic replicas independently.
- Operating with no quorum majority. Metadata changes cannot be committed safely; restore voter availability before attempting configuration changes.
- Finalizing a feature level before confirming rollback requirements. Check binary compatibility and the upgrade plan first.
- Manually altering metadata log files or internal metadata topics. Use supported cluster tools and Admin operations.

## Best practices

- Keep quorum health, broker health, and partition health as separate dashboard and runbook concerns.
- Use a stable node identity and role-specific listeners; validate advertised endpoints from the clients' network.
- Test controller failover and restart procedures in a representative environment.
- Record the current feature level before upgrades and before rollback windows close.

## Design checklist

- [ ] Is the controller quorum sized and placed so a majority survives expected failures?
- [ ] Can every broker reach the controller listener, and can clients reach advertised broker listeners?
- [ ] Are metadata and data replication monitored separately?
- [ ] Is the rollback impact of every feature-level change understood?

## Summary

KRaft stores cluster metadata in a replicated, ordered log. Controller voters commit that log, while brokers observe and apply its changes. This control-plane consensus is distinct from topic replication, so a healthy quorum and healthy payment or inventory partitions must be checked independently.

## Where to go next

Continue with [ZooKeeper-to-KRaft migration](06-zookeeper-to-kraft-migration.md), then see [replication and ISR](12-replication-isr-and-high-watermark.md) for user-data durability.
