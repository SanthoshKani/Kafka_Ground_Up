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

# 6. Migrating from ZooKeeper to KRaft

A financial cluster may have years of payment records and a strict change window. Replacing its metadata control plane is not a routine broker restart: the migration has to preserve topic, broker, and configuration state while ensuring that only one controller authority is active at a time. The same discipline applies to a retail cluster before seasonal traffic.

Kafka 4.x operates in KRaft mode. The repository still contains migration state and KRaft support for the ZooKeeper-to-KRaft transition used by supported 3.x upgrade paths, but that does not mean a 4.x cluster can be started as a ZooKeeper-mode cluster. A migration is a staged transition, and its exact prerequisite versions, metadata levels, and command sequence must match the release documentation for the source and target versions.

**What you will learn**

- Why migration is staged and which state must be preserved.
- How the source ZooKeeper metadata is transferred and observed.
- Which checks to complete before cutover and after the KRaft controller takes authority.
- Why rollback becomes constrained after the migration is finalized.

## Migration is a control-plane transition

ZooKeeper-era Kafka stored cluster metadata in ZooKeeper. KRaft stores it in the replicated `__cluster_metadata` log. During a supported migration, the cluster uses a migration state machine to coordinate the transition and mirror relevant metadata. Migration state is represented in metadata records, including migration-state records and controller registration readiness.

The system must avoid a split-brain control plane. The migration protocol coordinates the old and new authorities; operators must not improvise by starting arbitrary old and new controllers against the same cluster. The supported state machine and release-specific upgrade procedure are the source of truth for the actual transition.

```mermaid
stateDiagram-v2
  [*] --> ZK: Existing supported ZooKeeper cluster
  ZK --> DualWrite: Start migration-capable KRaft controller
  DualWrite --> KRaftReady: Metadata synchronized and readiness confirmed
  KRaftReady --> KRaftAuthoritative: Complete supported cutover
  KRaftAuthoritative --> Finalized: Finalize only after validation window
```

The diagram omits release-specific commands and version gates. In particular, it does not imply that any arbitrary 3.x release can migrate directly to any 4.x release.

## Readiness checks before the window

1. Inventory the current Kafka version, metadata version, broker IDs, topic assignments, ACLs, quotas, configs, and controller state.
2. Verify that the exact source release and the target release support the documented migration path. Confirm upgrade order and whether intermediate releases are required.
3. Check cluster health: no offline partitions, stable ISR, adequate disk, and no active partition reassignment that would complicate metadata comparison.
4. Back up configuration and capture Admin API snapshots of topics, configs, ACLs, and consumer groups. These snapshots aid validation; they are not a replacement for Kafka's data replication or a tested recovery plan.
5. Test the same sequence on a staging cluster with representative metadata volume and failure behavior.
6. Confirm controller quorum sizing, listener reachability, stable node IDs, time synchronization, and the availability of the supported migration tooling.
7. Freeze unrelated metadata changes for the cutover window. Producers and consumers normally continue using Kafka's client protocol, but application readiness should be tested.

## Transition and validation

During migration, the controller tracks the state and the brokers continue serving data under the supported transition rules. Monitor migration state, broker registration, controller quorum, metadata convergence, and partition health. Do not infer completion from a process being alive or a command returning success alone.

After cutover, compare the KRaft cluster's topics, partition assignments, configs, ACLs, and broker registrations with the captured baseline. Confirm the application data path with controlled produce/consume checks for `payment-events` and `inventory-movements`. Exercise a broker restart and a controller failover before the migration is considered operationally complete.

```mermaid
sequenceDiagram
  participant O as Operator
  participant Z as ZooKeeper-era controller state
  participant K as KRaft quorum
  participant B as Brokers
  O->>K: Start supported migration workflow
  K->>Z: Read or mirror metadata as defined by release procedure
  K->>B: Publish synchronized metadata and migration state
  B-->>K: Register and report readiness
  O->>K: Validate state and complete cutover
  K-->>O: Report final migration state
```

## Rollback and the point of no return

Before finalization, the supported procedure may permit returning to an earlier migration state. After the cluster commits KRaft-only metadata changes or finalizes a newer metadata feature, returning to ZooKeeper mode may no longer be valid. A binary rollback is not necessarily a metadata rollback.

For payment systems, define the freeze window, duplicate and replay handling, reconciliation plan, and escalation authority before the migration. For retail, run the migration before a traffic peak and maintain a safe path to pause nonessential consumers if freshness degrades. In both systems, avoid making unrelated topic or ACL changes during the transition.

## Key terms in this chapter

| Term | Meaning | First deep treatment |
| --- | --- | --- |
| Migration state | Metadata indicating progress through the control-plane transition. | Chapter 6 |
| Cutover | The supported point at which KRaft becomes authoritative. | Chapter 6 |
| Finalization | A migration/feature boundary after which rollback may be restricted. | Chapter 6 |
| Metadata version | The versioned representation of cluster metadata. | Chapter 5 |

## Anti-patterns to watch out for

- Treating migration as a binary swap. Metadata ownership changes through a coordinated state machine.
- Guessing a direct upgrade path. Confirm the source and target release sequence before scheduling the cutover.
- Declaring success because the brokers started. Compare metadata and exercise the real client data path.
- Assuming rollback remains possible after finalization. Record and enforce the rollback decision point.

## Best practices

- Rehearse the full transition and failure recovery on a staging cluster.
- Capture before-and-after metadata snapshots and compare them systematically.
- Keep operators, application owners, and incident responders in the change bridge.
- Make no unrelated config or topic changes during the migration window.

## Design checklist

- [ ] Is the exact migration path supported for these source and target releases?
- [ ] Are cluster health, backups, validation queries, and rollback criteria documented?
- [ ] Are ZooKeeper and KRaft states monitored through the supported migration tooling?
- [ ] Has the team defined what it will do if the cutover stalls?

## Summary

ZooKeeper-to-KRaft migration transfers control-plane authority through a release-supported state machine. The safe process is version-specific: rehearse it, capture the old state, validate metadata and data service after cutover, and treat finalization as a possible rollback boundary.

## Where to go next

Read [KRaft metadata as a log](05-kraft-metadata-as-a-log.md) for the destination architecture and [operating and recovering clusters](27-operating-and-recovering-clusters.md) for change runbooks.
