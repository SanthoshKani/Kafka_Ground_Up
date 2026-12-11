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

# 29. Deployment, Kubernetes, and multi-datacenter

Running Kafka in containers does not make its storage or network requirements disappear. A broker's identity, persistent log directories, advertised endpoints, and graceful shutdown behavior must survive pod replacement. For finance, losing quorum or partition availability during payment peaks is a business incident; for retail, a cluster that restarts during a sale can make inventory projections stale.

Kafka provides the broker and controller processes, client protocols, and operational interfaces. A Kubernetes deployment system supplies orchestration around them; Kafka itself does not define a universal operator or cluster manifest.

**What you will learn**

- How to map Kafka process identity and storage to stateful deployment.
- Which network and shutdown details commonly break containerized clusters.
- When to use independent datacenter clusters and cross-cluster replication.

## Identity, storage, and networking

Give each node a stable `node.id`, a persistent data volume, and an explicit role. Configure `process.roles` for broker, controller, or combined operation. Ensure `listeners` bind to reachable interfaces and `advertised.listeners` publish addresses that clients can actually resolve from their network.

A pod becoming ready means only what its readiness check tests. It should not be confused with quorum membership, partition ISR health, or application data freshness. Persistent volumes need adequate performance and capacity for the broker's write, index, and page-cache workload. Use rack awareness such as `broker.rack` when the deployment spans failure zones and replica placement should account for them.

```mermaid
flowchart TD
  Stateful[Stateful node identity] --> Volume[Persistent log volume]
  Stateful --> Network[Stable service and advertised endpoint]
  Network --> Client[Producer and consumer clients]
  Stateful --> Shutdown[Graceful termination window]
  Shutdown --> Leader[Leadership moves before process exits]
  Volume --> Recovery[Restart recovers local log and state]
```

## Graceful shutdown and rolling operations

Orchestrators terminate processes. Kafka's controlled shutdown and broker lifecycle logic can move leadership and close resources more cleanly than an abrupt process kill, but it does not eliminate the need for replication and maintenance planning. Configure termination grace periods to exceed the expected controlled shutdown time, and test the behavior under load.

A deployment should gate rolling restarts on cluster health: controller quorum, offline partitions, ISR shrink, disk status, and active reassignments. Restart one failure domain at a time. Ensure that clients use advertised addresses and that inter-broker and controller listeners are reachable under network policy.

## Multi-datacenter design

A single stretched cluster has shared metadata and partition leadership across locations, so network latency, quorum placement, and cross-site failure behavior become central design constraints. Independent clusters connected with MirrorMaker 2 create separate failure domains, but replication is asynchronous and offsets may differ.

For payments, define which region accepts writes, how the `payment-events` stream is replicated, how consumer offsets are recovered, and how duplicate business events are reconciled. For retail, an active/passive design may simplify ownership of `inventory-movements`; active-active requires explicit conflict and inventory reservation semantics.

```mermaid
flowchart LR
  subgraph Primary region
    P[Payment services] --> K1[(Kafka cluster A)]
  end
  K1 --> MM[MirrorMaker 2]
  MM --> K2[(Kafka cluster B)]
  K2 --> DR[Recovery consumers]
  DR --> L[Ledger projection]
  Plan[Cutover plan: routing, offsets, reconciliation] -. governs .-> DR
```

Separate cluster replication is not synchronous replication and is not a zero-data-loss promise. Measure replication lag, test consumer offset translation, and document the direction of replication and the authority for each key.

## Key terms in this chapter

| Term | Meaning | First deep treatment |
| --- | --- | --- |
| Persistent volume | Storage that remains associated with a Kafka node across process replacement. | Chapter 29 |
| Advertised listener | A broker endpoint returned to clients for subsequent connections. | Chapter 4 |
| Rack awareness | Replica placement that accounts for broker failure domains. | Chapter 12 |
| Multi-datacenter replication | Asynchronous replication between distinct Kafka clusters. | Chapter 21 |

## Anti-patterns to watch out for

- Using ephemeral storage for broker logs. Pod recreation can remove the node's local replica.
- Publishing an internal-only listener to clients. Metadata may point clients at unreachable addresses.
- Restarting every broker at once. This can remove leadership and ISR simultaneously.
- Assuming two clusters provide synchronous failover. Define replication lag and offset recovery behavior.
- Stretching a quorum across high-latency links without testing. Consensus and recovery depend on network timing.

## Best practices

- Map broker identity to durable storage and predictable network endpoints.
- Use health gates before rolling restart and scale operations.
- Use rack placement aligned with actual failure domains.
- Rehearse regional failover and failback with consumer groups and business reconciliation.

## Design checklist

- [ ] Are node IDs stable and log volumes persistent?
- [ ] Can clients resolve every advertised endpoint?
- [ ] Are readiness and liveness probes tied to meaningful conditions?
- [ ] Is termination grace sufficient for Kafka's shutdown path?
- [ ] Is cross-region ownership and offset translation explicitly tested?

## Summary

Reliable container deployment preserves Kafka's node identity, local data, network reachability, and graceful lifecycle. Multi-datacenter replication creates a separate recovery path, but it remains asynchronous and requires an application-level cutover and reconciliation plan.

## Where to go next

Read [KRaft metadata](05-kraft-metadata-as-a-log.md), [Connect and MirrorMaker 2](21-connect-operations-and-mirrormaker2.md), and [operating and recovering clusters](27-operating-and-recovering-clusters.md).
