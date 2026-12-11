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

# 23. Command-line tools reference

An operator investigating delayed fraud decisions should be able to answer three questions quickly: are `payment-events` being written, are replicas healthy, and is the `fraud-scorer` group advancing? Kafka's command-line tools expose the same APIs used by clients and administrators, but several operations are destructive or affect availability. Read the command's help for the exact release before applying flags.

The scripts are wrappers around Java tools. Their names are organized by task rather than by a single shell interface. Use the bootstrap option appropriate to the target (broker, controller, or Connect REST endpoint) and do not assume that a command-line success proves a downstream business effect.

**What you will learn**

- Which command families inspect or change topics, groups, configs, and KRaft.
- How to build a safe finance or retail troubleshooting sequence.
- Which actions require a stopped group or a maintenance window.

## Tool families at a glance

| Need | Tool family | Example use | Risk |
| --- | --- | --- | --- |
| Create, describe, alter, delete topics | `kafka-topics` | Inspect `payment-events` partitions and leaders | Delete and partition changes are consequential |
| Produce or consume test records | `kafka-console-producer`, `kafka-console-consumer` | Verify a controlled `inventory-movements` path | A test record may affect real business state |
| Inspect consumer groups | `kafka-consumer-groups` | Check `fraud-scorer` group offsets and lag | Offset reset changes replay position |
| Inspect or alter configs | `kafka-configs` | Read topic retention or client quotas | Dynamic changes can affect live traffic |
| Format storage | `kafka-storage` | Generate a cluster ID and format an empty node | Formatting the wrong directory risks data loss |
| Inspect log segments | `kafka-dump-log` | Examine a copied segment or controlled test data | Raw output can include sensitive payloads |
| Manage ACLs | `kafka-acls` | Audit access to `payment-events` | Incorrect ACL changes can lock out services |
| Run performance tests | producer/consumer performance tools | Establish a baseline in a test cluster | Never benchmark production without approval |
| Manage Streams or Connect | component-specific scripts and REST | Inspect app groups or connector tasks | Reset or restart can repeat side effects |

```mermaid
flowchart TD
  S[Symptom: fraud decision delayed] --> T[Describe payment-events topic]
  T --> R[Check leader, replicas, ISR]
  R --> G[Describe fraud-scorer group]
  G --> C[Compare committed offsets and log end]
  C --> M{Broker, consumer, or external dependency?}
  M -->|Broker| O[Inspect broker and KRaft health]
  M -->|Consumer| A[Inspect assignment, errors, poll progress]
  M -->|External| D[Inspect ledger or fraud service latency]
```

## Common read-only workflows

Inspect a topic and its configurations before changing them. For `payment-events`, confirm partition count, replicas, leader, and ISR. For `inventory-levels`, confirm `cleanup.policy` is intentionally compacted and do not infer that the latest value alone is a complete movement history.

For group lag, describe the group and compare committed offsets with log-end offsets per partition. The consumer-group tool reports a snapshot; it is not a continuous freshness metric. During an incident, capture the output before altering offsets.

Use the quorum/metadata tooling for controller state and feature levels. A broker bootstrap endpoint and a controller bootstrap endpoint are not interchangeable for every command; use the documented flag for the deployed configuration.

## Safe commands and destructive gates

```bash
# Inspect topic partition and replica state.
bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --describe --topic payment-events

# Inspect a consumer group's members and offsets.
bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group fraud-scorer

# Read the configuration of a retail topic.
bin/kafka-configs.sh --bootstrap-server localhost:9092 \
  --entity-type topics --entity-name inventory-levels --describe
```

Before resetting a group, stop all consumers in that group, capture the current offsets, choose a specific target, and verify side-effect idempotency. Before deleting records, establish that retention, replay, and legal requirements permit it. Before formatting storage, verify the target directory is empty and belongs to the intended node.

```mermaid
sequenceDiagram
  participant Op as Operator
  participant A as Admin tool
  participant K as Kafka cluster
  participant App as inventory-service
  Op->>App: Stop or quiesce group
  Op->>A: Capture current offsets
  A->>K: Describe group and topic boundaries
  K-->>A: Per-partition snapshot
  Op->>Op: Review replay and idempotency plan
  Op->>A: Apply narrowly scoped offset change
  A->>K: Alter group offsets
  Op->>App: Restart and verify projection
```

## Key terms in this chapter

| Term | Meaning | First deep treatment |
| --- | --- | --- |
| Bootstrap server | An initial endpoint used by a client to discover cluster metadata. | Chapter 4 |
| Group reset | An administrative change to a consumer group's committed offsets. | Chapter 22 |
| Storage formatting | Initializing Kafka's data directory with cluster and node identity. | Chapter 3 |
| Quorum inspection | Reading controller-voter and metadata-quorum health. | Chapter 5 |

## Anti-patterns to watch out for

- Resetting a live consumer group. Members may overwrite or race with the administrative change.
- Running console producers against production without a safe test key and payload. The record may trigger real payment or inventory work.
- Treating `--describe` output as a live dashboard. Capture time and repeat it to identify movement.
- Formatting a directory based only on its name. Verify node identity, mount, and contents first.

## Best practices

- Begin with read-only topic, group, and quorum inspection.
- Keep approved command examples with named topics and explicit clusters.
- Capture before/after state for reassignment, deletion, ACL, and offset operations.
- Prefer Admin automation with validation and audit logging for repeated changes.

## Design checklist

- [ ] Is the target cluster and endpoint unambiguous?
- [ ] Is the command read-only, reversible, or destructive?
- [ ] Are consumers stopped before offset changes?
- [ ] Can the resulting business effects be reconciled?

## Summary

Kafka command-line tools are practical Admin and client interfaces for inspection and change. Safe operation starts with read-only evidence, a narrow target, and an explicit recovery plan for destructive actions.

## Where to go next

Use [Admin API operations](22-admin-api-and-cluster-operations.md) for automation and [operating and recovering clusters](27-operating-and-recovering-clusters.md) for incident response.
