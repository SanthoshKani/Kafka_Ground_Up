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

# 14. Tiered storage

The `compliance-archiver` may need to replay years of `compliance-audit` records, while brokers need local disks for current writes and low-latency reads. Tiered storage separates a partition's hot local history from older remote segments. It can reduce the amount of local disk needed for long retention, but it does not replace replication or provide a general-purpose backup.

Kafka defines remote-storage plugin interfaces and the lifecycle around them. It does not ship a production object-store provider. A deployment must select, configure, secure, and operate a compatible provider.

**What you will learn**

- How local and remote retention relate.
- Which broker and topic settings enable remote storage.
- Why a segment becomes remotely readable only after the remote lifecycle completes.
- How to reason about outages, cost, and data recovery.

## What moves to remote storage

Remote storage works at segment granularity. The broker rolls a local log segment; the remote log manager asks the configured `RemoteStorageManager` to copy segment data and indexes, and metadata about the remote segment is maintained by a `RemoteLogMetadataManager`. A segment is not remotely readable merely because upload has started: data and its metadata need to be available.

Consumers use the normal Kafka fetch APIs for remote offsets. The broker and remote provider handle lookup and retrieval, but remote reads can have different latency and failure characteristics than local reads. Replication factor and in-sync replicas continue to describe local Kafka replicas; a remote object is not counted as another ISR member.

```mermaid
flowchart LR
  W[Producer appends records] --> A[Active local segment]
  A --> R[Segment rolls]
  R --> U[RemoteStorageManager copies data and indexes]
  U --> M[Remote metadata published]
  M --> L[Local retention can reclaim eligible segment]
  C[Consumer requests old offset] --> B[Broker fetch path]
  B --> M
  B --> O[Remote provider read]
```

## Overall retention and local retention

`retention.ms` and `retention.bytes` describe the topic's overall retained history. `local.retention.ms` and `local.retention.bytes` describe the local copy. A local value of `-2` means inherit the corresponding overall retention setting; the local retention cannot exceed overall retention. Local deletion waits until remote copying succeeds.

The broker-side feature is controlled with `remote.log.storage.system.enable`, and topic-level enablement uses `remote.storage.enable`. Remote storage also requires a provider class and its own metadata manager configuration. These settings are not sufficient by themselves: the provider must satisfy the API's consistency and availability expectations, and the cluster's authentication and authorization must protect remote data.

For `compliance-audit`, plan remote retention in business and legal units, keep a local hot window sized for operational investigations, and document deletion and legal-hold procedures. For `order-events`, remote retention can support a bounded replay horizon for rebuilding analytics; make the maximum replay delay and the cost of remote reads explicit.

```mermaid
sequenceDiagram
  participant C as compliance-archiver
  participant B as Kafka broker
  participant R as Remote provider
  participant M as Remote metadata manager
  C->>B: Fetch offset outside local retention
  B->>M: Locate remote segment
  M-->>B: Segment metadata and range
  B->>R: Read segment bytes
  R-->>B: Segment data
  B-->>C: Records through normal fetch response
```

## Configuration and lifecycle

Enable the remote-storage system at the broker and configure the provider and metadata manager. Then enable `remote.storage.enable` on selected topics and define the local-retention relationship. Validate the settings against the exact release and provider implementation; provider class names and retry behavior are not universal Kafka defaults.

Disabling a tiered topic requires an explicit data decision. Setting `remote.storage.enable=false` requires `remote.log.delete.on.disable=true` when remote deletion is intended. If remote data should remain readable, the documented procedure is to disable copying rather than disable remote storage. Remote cleanup is asynchronous. Do not remove remote objects manually based on a guessed file layout.

Kafka's test fixtures include local test providers, but a local filesystem test implementation is not an object-store durability solution. Before production rollout, test a complete segment copy, remote fetch, local cleanup, broker restart, provider outage, and topic-disable path.

## Key terms in this chapter

| Term | Meaning | First deep treatment |
| --- | --- | --- |
| Tiered storage | Segment-based storage split between broker-local and remote copies. | Chapter 14 |
| Remote segment | A rolled log segment stored through a remote-storage provider. | Chapter 14 |
| `RemoteStorageManager` | SPI responsible for remote segment data and indexes. | Chapter 35 |
| `RemoteLogMetadataManager` | SPI responsible for remote segment metadata and lifecycle state. | Chapter 14 |
| Local retention | The limit on how much historical data remains on broker-local disks. | Chapter 14 |

## Anti-patterns to watch out for

- Treating remote storage as a backup. It shares the Kafka topic lifecycle and provider failure domain.
- Assuming a segment is readable as soon as upload begins. Wait for successful data and metadata publication.
- Removing provider objects manually. Use Kafka's supported lifecycle and allow asynchronous cleanup to complete.
- Setting local retention larger than overall retention. Validate the effective relationship before enabling a topic.

## Best practices

- Test remote read, provider outage, broker restart, and deletion with the production provider.
- Monitor copy failures, remote read latency, storage growth, and provider-side costs.
- Keep authorization, encryption, and retention policy consistent across local and remote copies.
- Use tiered storage for historical access with an explicit latency and availability budget.

## Design checklist

- [ ] Is a production-capable remote provider configured on every eligible broker?
- [ ] Are local and overall retention settings consistent?
- [ ] Is the segment-copy completion boundary understood by operators?
- [ ] Are deletion, legal hold, and provider outage procedures tested?

## Summary

Tiered storage moves rolled segments to a configured remote provider and can shorten local retention while preserving a longer history. It depends on provider behavior and asynchronous metadata lifecycle, so it must be designed and tested separately from Kafka's local replication guarantees.

## Where to go next

See [log segments and retention](13-log-segments-retention-and-compaction.md) for the local log and [operating and recovering clusters](27-operating-and-recovering-clusters.md) for maintenance procedures.
