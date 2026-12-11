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

# 4. Architecture: brokers, controllers, and the request path

Kafka is a distributed system with a **data plane** for application records and a **control plane** for cluster metadata. The separation is essential: a payment record is appended to a topic-partition log; a topic creation or replica reassignment changes metadata that tells brokers how the cluster is arranged.

**What you will learn**

- How brokers, controllers, partition leaders, and coordinators divide responsibilities.
- How a payment or order record crosses the network into a partition log.
- Why metadata replication and partition replication are separate mechanisms.

## The moving parts

| Component | Responsibility |
| --- | --- |
| Producer client | Serialize records, select partitions, batch data, and send Produce requests to leaders. |
| Consumer client | Fetch records, maintain per-partition positions, participate in group coordination when subscribed. |
| Broker | Serve client requests, host partition replicas, and run broker-side services such as group coordination. |
| Partition leader | Handle normal produce appends and client fetches for that partition. |
| Follower replica | Fetch and append the leader's batches to maintain a replica copy. |
| Controller | Process cluster metadata changes and publish updated metadata state. |
| KRaft quorum | Replicate the metadata log among controller voters using Raft consensus. |
| Kafka Streams | Run an application topology using Kafka topics, local state, producer and consumer clients. |
| Kafka Connect | Run source/sink tasks and manage movement between Kafka and external systems. |
| Admin client | Request topic, configuration, group, security, and cluster operations. |

Depending on deployment, a Kafka node can run broker and controller roles together or use separate nodes for those roles. A controller is not a special client-side proxy for all application records. The active controller handles metadata operations; brokers handle ordinary Produce and Fetch paths for their partitions.

## Two different replication domains

KRaft replicates **cluster metadata**. Topic-partition replication copies **record batches**. The components, data, and failure handling differ:

```mermaid
flowchart TB
  subgraph CP["Control plane: cluster metadata"]
    ADMIN["Admin operation"] --> QC["Active QuorumController"]
    QC --> ML[("KRaft metadata log")]
    ML --> MI["Metadata images on nodes"]
    MI -. "assignments, leaders, configs" .-> BR["Broker runtime"]
  end

  subgraph DP["Data plane: application records"]
    APP["Payment / retail producer"] --> LEAD["Partition leader broker"]
    LEAD --> PL[("Topic-partition log")]
    FOLLOW["Follower replicas"] -->|Fetch and append batches| LEAD
    CONS["Consumer group"] -->|Fetch| LEAD
  end
```

An event does not become durable because it was written to the KRaft metadata log. The metadata log does not hold ordinary payment or order payloads. Conversely, a record append does not by itself create a topic or assign replicas; those are metadata operations. The active `QuorumController` processes metadata mutations and appends metadata records to the Raft log; metadata loading and publication materialize that state for broker components.

## KRaft in practical terms

KRaft is Kafka's Raft-based metadata architecture. Controller voters maintain a replicated metadata log. One controller is active for metadata mutations; other voters can follow and replay committed metadata. When the active controller changes, the quorum elects another leader and metadata processing continues according to quorum availability and protocol state.

The metadata log records changes such as broker registration, topic and partition assignments, configurations, ACLs, and feature levels. Metadata snapshots bound replay work. Brokers build a metadata image and use it to configure their local runtime, including which partition replicas they host and who is leader.

KRaft consensus is a quorum protocol: the cluster needs a functioning majority of controller voters to make progress on metadata mutations. That quorum count is separate from the ISR and replica count for a user-data partition. A healthy metadata quorum does not mean every data partition has healthy replicas, and a data ISR does not make the controller quorum available.

## A record's path across the network

The Java client owns serialization, protocol version selection, request framing, retries, and correlation of responses. Application code should use the supported client APIs rather than constructing protocol frames:

```text
ProducerRecord
  -> KafkaProducer obtains metadata and serializes key/value
  -> partition choice and RecordAccumulator batch
  -> Sender / NetworkClient produce request
  -> broker network processor and request handler
  -> KafkaApis validation and authorization
  -> ReplicaManager -> Partition -> UnifiedLog
  -> Produce response -> Future or callback
```

The wire protocol is a versioned binary request/response protocol over persistent TCP connections. A client starts with bootstrap addresses, obtains metadata, and sends a partition request to the current leader. A request can contain records for multiple partitions, and failures can be reported per partition. TLS and SASL operate at the connection/authentication boundary; authorization and quotas affect broker request handling. More is covered in [security](25-security-tls-sasl-acls.md).

The server-side Produce path in this source version includes `KafkaApis.handleProduceRequest`, which checks transactional authorization, resolves topic identity, performs topic authorization and record validation, then calls `ReplicaManager.handleProduceAppend`. The replica manager delegates appends to partition/log code and may delay the response until the requested acknowledgement condition or timeout. This is why a successful `send` result must be understood as a broker response under configured semantics, not a vague promise that every system has finished processing the event.

## Protocol framing and broker request handling

The Java API is not the wire format. Kafka clients encode a request frame containing a size prefix, a request header, and an API-specific body. The header identifies the API key and version, a correlation ID, and client ID. The response echoes the correlation ID so an asynchronous client can match it to an outstanding request.

```text
Request:  int32 frame-size | request header | versioned request body
Response: int32 frame-size | response header | versioned response body

Request header: API key + API version + correlation ID + client ID
```

The API version selects the body schema and can affect behavior, not just optional fields. Clients discover supported API versions and choose a usable overlap with the broker. Flexible protocol versions use compact encodings and tagged fields; readers must parse the version-specific schema rather than assume one fixed layout.

At a high level, broker networking accepts and frames socket data, network processor threads parse requests and place them on a request channel, handler code dispatches to the API implementation, and responses return through the connection. In this repository, `SocketServer`, `Processor`, `RequestChannel`, and `KafkaApis` mark these boundaries. This is a concurrent asynchronous path; it is not a guarantee that every request maps one-to-one to a handler thread or disk operation.

## Where a broker stores data

Each broker hosts local replicas for some topic-partitions. A partition's leader appends to its local log; follower replicas fetch batches from the leader and append them. A local log is managed through Kafka's storage abstractions and is made of segment files and indexes. The operating system page cache participates in file I/O; an acknowledgement is not inherently a per-record forced disk flush.

The record-flow implementation centers on `KafkaApis`, `ReplicaManager`, `Partition`, and `UnifiedLog`. The controller and metadata-image path informs the broker of assignments and leadership, but does not replace these data-path components. See [replication and durability](12-replication-isr-and-high-watermark.md) and [log storage](13-log-segments-retention-and-compaction.md).

## Broker coordination services

Some protocol work is routed to coordinators rather than ordinary topic partition leaders:

- The **group coordinator** manages consumer-group membership and committed offsets.
- The **transaction coordinator** manages transactional producer identity and transaction state.
- The **share coordinator** tracks share-group consumption and record outcomes.

Coordinator state is persisted and reconstructed using Kafka-owned state/log mechanisms. The client API still drives part of the interaction; for example, the consumer's `poll` loop participates in group management. Coordinator progress is not the same as topic-record replication. See [consumers and groups](08-consumers-groups-offsets-and-rebalances.md) and [transactions](15-delivery-guarantees-idempotence-and-transactions.md).

## Trace the architecture with an order event

1. An order service builds `OrderPlaced` and selects `orderId` as the key.
2. The producer discovers the current leader for the selected partition and sends a batch to that broker.
3. The leader validates and appends the batch to the partition log.
4. Assigned followers fetch from the leader; replica progress and ISR affect the acknowledgement condition.
5. A fulfillment consumer group fetches the record and eventually commits its next offset.
6. A KRaft metadata change—for example, a partition reassignment—can alter placement or leadership without carrying the order payload through the metadata log.

The same record journey applies to `PaymentAuthorized`; only the domain event, key, authorization policy, and downstream processing change.

## Common architecture mistakes

- Treating controller quorum replication as user-record replication.
- Sending every application request through one fixed broker rather than following metadata to the partition leader.
- Assuming a topic has one leader or one global order; leadership is per partition.
- Assuming the Admin client is a data producer or that creating a topic stores application events.
- Assuming a controller failure necessarily makes already available partition data unreadable; data availability depends on partition leaders and replicas.
- Treating coordinator offsets as records removed from the application topic.

```mermaid
sequenceDiagram
  participant App as order-service
  participant Meta as Client metadata cache
  participant Broker as Broker network handler
  participant Leader as Partition leader
  participant Log as order-events partition log
  App->>Meta: Bootstrap and discover leaders
  Meta-->>App: Partition leader endpoint
  App->>Broker: Produce request
  Broker->>Leader: Dispatch request to local partition
  Leader->>Log: Validate and append batch
  Log-->>App: Produce response with offsets
```

## Key terms in this chapter

| Term | Meaning | First deep treatment |
| --- | --- | --- |
| Broker | A Kafka server that handles requests and hosts partition replicas. | Chapter 4 |
| Controller | The service that coordinates cluster metadata changes. | Chapter 5 |
| Leader replica | The replica that serves normal writes for one partition. | Chapter 12 |
| Coordinator | A broker-side service for group or transaction protocols. | Chapter 16 |

## Anti-patterns to watch out for

- Treating the controller as the leader for every topic partition. The controller handles metadata; each partition has its own data leader.
- Assuming KRaft metadata replication also replicates payment records. Partition replication is a separate data-plane mechanism.
- Sending every request to one broker forever. Use bootstrap metadata and let the client route to partition leaders.

## Best practices

- Trace a request through client metadata, network handling, partition logic, and storage.
- Identify whether a failure is in the control plane, data plane, or coordinator protocol before changing configuration.
- Keep public client behavior separate from internal broker implementation details.

## Design checklist

- [ ] Is the client connecting to advertised addresses it can actually reach?
- [ ] Are metadata quorum and partition replica health monitored separately?
- [ ] Does the diagram distinguish metadata changes from record appends?

## Summary

Kafka divides work among clients, brokers, partition leaders, controllers, and coordinators. Metadata consensus maintains cluster topology, while partition replication protects record logs; confusing those paths leads to incorrect diagnoses.

## Where to go next

Continue to [Java producers](07-java-producers.md), or read [replication and durability](12-replication-isr-and-high-watermark.md) to understand what happens after the leader accepts the append.
