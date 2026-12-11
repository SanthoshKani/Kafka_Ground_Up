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

# Appendix B. Glossary

This glossary collects the terms used across the book. Follow the chapter link for the longer explanation and use-case context.

```mermaid
flowchart LR
  Event["Business event"] --> Record["Serialized Kafka record"]
  Record --> Batch["Record batch"]
  Batch --> Partition["Ordered partition log"]
  Partition --> Replica["Leader + follower replicas"]
  Partition --> Consumer["Consumer position"]
  Consumer --> Commit["Committed group offset"]
  Cluster["KRaft metadata quorum"] -. manages cluster metadata .-> Replica
```

This is a concept map, not a complete protocol or timing diagram. The records, replica state, consumer position, and committed offset are distinct state owned by different components.

## A–C

| Term | Definition | Chapter |
| --- | --- | --- |
| **Acknowledgement (`acks`)** | Producer setting for how much broker response is awaited: none, leader, or current ISR-based acknowledgement. | [Replication](12-replication-isr-and-high-watermark.md) |
| **Admin client** | Java client for cluster metadata and administrative operations; not a producer or consumer. | [Admin](22-admin-api-and-cluster-operations.md) |
| **At-least-once** | Processing arrangement where a failure can repeat work because progress is committed after processing. | [Guarantees](15-delivery-guarantees-idempotence-and-transactions.md) |
| **At-most-once** | Processing arrangement where committing before durable work can cause the work to be lost. | [Guarantees](15-delivery-guarantees-idempotence-and-transactions.md) |
| **Batch / record batch** | Encoded group of records used for network transfer, storage, compression, and replication. | [Producer](07-java-producers.md), [storage](13-log-segments-retention-and-compaction.md) |
| **Broker** | Kafka server role that handles client requests and hosts partition replicas. | [Architecture](04-architecture-brokers-and-request-path.md) |
| **Callback** | Producer completion handler invoked for a send result; keep it short and non-blocking. | [Producer](07-java-producers.md) |
| **Changelog** | Keyed record history that can represent changes to state; Streams and compacted topics commonly use the concept. | [Streams](17-kafka-streams-model.md), [storage](13-log-segments-retention-and-compaction.md) |
| **Client ID** | Client-supplied identifier useful for logging, metrics, and quota attribution; not authentication. | [Security](25-security-tls-sasl-acls.md) |
| **Commit (consumer offset)** | Store a group's next position for a topic-partition so it can resume later. | [Consumers](08-consumers-groups-offsets-and-rebalances.md) |
| **Compaction** | Background cleanup policy that can retain the latest state per key rather than every historical value. | [Storage](13-log-segments-retention-and-compaction.md) |
| **Consumer group coordinator** | Broker-side service that manages group membership and group offset requests for a group. | [Consumers](08-consumers-groups-offsets-and-rebalances.md) |
| **Coordinator runtime** | Shared broker-side execution and persistence framework used by coordinator domains; domain services supply their own state and protocol behavior. | [Coordinators](16-coordinators-and-internal-state.md) |
| **Consumer** | Client that fetches and deserializes records, tracks positions, and may participate in a group. | [Consumers](08-consumers-groups-offsets-and-rebalances.md) |
| **Consumer group assignor** | Component that computes partition ownership for consumer group members; runs on a client leader with the classic protocol and on the coordinator with KIP-848. | [Consumers](08-consumers-groups-offsets-and-rebalances.md), [Extensions](35-extending-kafka.md) |
| **Consumer group** | Members sharing a group ID that coordinate partition assignments and group offsets. | [Consumers](08-consumers-groups-offsets-and-rebalances.md) |
| **Consumer protocol (KIP-848)** | Server-coordinated consumer-group protocol with incremental assignment reconciliation; distinct from the classic protocol. | [Consumers](08-consumers-groups-offsets-and-rebalances.md) |
| **Consumer position** | In-memory next offset the running consumer will return for one partition. | [Consumers](08-consumers-groups-offsets-and-rebalances.md) |
| **Controller** | KRaft component that processes and publishes cluster metadata changes. | [Architecture](04-architecture-brokers-and-request-path.md) |
| **Converter (Connect)** | Connect extension that maps Connect schema/value objects to Kafka bytes and back. | [Connect](20-kafka-connect-architecture-and-development.md) |
| **Correlation ID** | Request identifier echoed in a protocol response so an asynchronous client can match it to an outstanding request. | [Architecture](04-architecture-brokers-and-request-path.md) |
| **Control plane** | KRaft metadata and cluster-management path, separate from application record traffic. | [Architecture](04-architecture-brokers-and-request-path.md) |
| **Create-topic policy** | Controller extension that validates topic-creation request metadata against configured policy. | [Extensions](35-extending-kafka.md) |

## D–L

| Term | Definition | Chapter |
| --- | --- | --- |
| **Data plane** | Produce/fetch and partition-log path carrying application records. | [Architecture](04-architecture-brokers-and-request-path.md) |
| **Deserializer** | Client extension converting key/value bytes back into an application type. | [Events](02-events-topics-partitions-keys-offsets.md) |
| **Event** | Business fact represented by an application payload; Kafka transports it as a record. | [Why Kafka](01-why-kafka-and-event-streaming.md) |
| **Event time** | Application-defined time the business event occurred; distinct from append or processing time. | [Storage](13-log-segments-retention-and-compaction.md), [Streams](17-kafka-streams-model.md) |
| **Fetch** | Client request that reads records from assigned partition leaders; distinct from follower replication fetches. | [Consumers](08-consumers-groups-offsets-and-rebalances.md), [architecture](04-architecture-brokers-and-request-path.md) |
| **Follower** | Replica that fetches batches from a partition leader and appends them locally. | [Replication](12-replication-isr-and-high-watermark.md) |
| **High watermark (HW)** | Replication visibility boundary used in partition read/acknowledgement behavior. | [Replication](12-replication-isr-and-high-watermark.md) |
| **Idempotent producer** | Producer protocol behavior that prevents duplicate appends from eligible retries; not application-wide deduplication. | [Guarantees](15-delivery-guarantees-idempotence-and-transactions.md) |
| **ISR (in-sync replica set)** | Replicas currently considered sufficiently caught up for the partition's replication and acknowledgement rules. | [Replication](12-replication-isr-and-high-watermark.md) |
| **Key** | Optional serialized record field used by applications for identity and commonly by producer partitioning. | [Events](02-events-topics-partitions-keys-offsets.md) |
| **KRaft** | Kafka's Raft-based metadata quorum and controller architecture. | [Architecture](04-architecture-brokers-and-request-path.md) |
| **Lag** | Difference between a chosen end boundary and consumer progress; exact metric semantics vary. | [Consumers](08-consumers-groups-offsets-and-rebalances.md), [observability](30-monitoring-metrics-and-alerting.md) |
| **Leader** | Current replica that accepts ordinary produce appends and serves normal fetches for a partition. | [Replication](12-replication-isr-and-high-watermark.md) |
| **Leader epoch** | Version of partition leadership history used during leader changes and replica reconciliation. | [Replication](12-replication-isr-and-high-watermark.md) |
| **Member epoch / generation** | Group protocol version marker used to identify a member's current group state; exact fields and lifecycle depend on the protocol. | [Coordinators](16-coordinators-and-internal-state.md) |
| **Log** | Ordered partition history represented by batches and stored in segments. | [Storage](13-log-segments-retention-and-compaction.md) |
| **Log end offset (LEO)** | Next logical offset at the end of one replica's local log. | [Replication](12-replication-isr-and-high-watermark.md) |
| **Log start offset** | Earliest current readable/logical offset after retention or deletion advances the beginning. | [Storage](13-log-segments-retention-and-compaction.md) |
| **Listener** | Broker network endpoint associated with a security protocol and advertised address. | [Security](25-security-tls-sasl-acls.md) |
| **MirrorMaker 2** | Kafka Connect-based set of connectors for replication between Kafka clusters and offset checkpoints. | [Connect operations](21-connect-operations-and-mirrormaker2.md) |

## M–R

| Term | Definition | Chapter |
| --- | --- | --- |
| **Metadata image** | In-memory materialized view of cluster metadata consumed by runtime components. | [Architecture](04-architecture-brokers-and-request-path.md) |
| **Metrics reporter** | Extension that observes metric lifecycle and exports metrics to another system. | [Extensions](35-extending-kafka.md) |
| **Minimum ISR** | Server-side threshold that can reject writes when too few replicas remain in sync. | [Replication](12-replication-isr-and-high-watermark.md) |
| **Offset commit** | Persistence of a group's next position, distinct from a log append or a record acknowledgement. | [Consumers](08-consumers-groups-offsets-and-rebalances.md) |
| **Offset** | Logical position within one partition; not a global ID, timestamp, or byte address. | [Events](02-events-topics-partitions-keys-offsets.md) |
| **Partition** | Independently ordered log shard, replication unit, and usual consumer-group assignment unit. | [Events](02-events-topics-partitions-keys-offsets.md) |
| **Partition assignment** | Mapping of topic-partitions to consumer members in a group or to assigned replicas on brokers, depending on context. | [Consumers](08-consumers-groups-offsets-and-rebalances.md), [replication](12-replication-isr-and-high-watermark.md) |
| **Partitioner** | Producer component choosing a partition when the record does not specify one explicitly. | [Producer](07-java-producers.md), [extensions](35-extending-kafka.md) |
| **Principal builder** | Authentication extension that constructs the Kafka principal used for authorization decisions. | [Extensions](35-extending-kafka.md) |
| **Producer** | Client that serializes, routes, batches, and sends records to Kafka. | [Producer](07-java-producers.md) |
| **Record** | Kafka's logical key/value/timestamp/header unit carried within a record batch. | [Events](02-events-topics-partitions-keys-offsets.md) |
| **Rebalance** | Group membership/assignment transition that changes partition ownership among consumers. | [Consumers](08-consumers-groups-offsets-and-rebalances.md) |
| **Replication factor** | Number of assigned replicas for each partition. | [Replication](12-replication-isr-and-high-watermark.md) |
| **Retention** | Policy determining how long or how much topic data is kept before eligible removal. | [Storage](13-log-segments-retention-and-compaction.md) |
| **Request/response protocol** | Versioned binary client-broker message format; distinct from Java Producer/Consumer APIs. | [Architecture](04-architecture-brokers-and-request-path.md) |
| **Raft** | Consensus algorithm used by the KRaft metadata quorum to replicate metadata state. | [Architecture](04-architecture-brokers-and-request-path.md) |
| **Serializer** | Client extension converting an application key/value into bytes. | [Events](02-events-topics-partitions-keys-offsets.md) |
| **Segment** | File-backed range of a partition log; the active segment receives new appends. | [Storage](13-log-segments-retention-and-compaction.md) |
| **Source offset (Connect)** | Position in an external source system used by a source connector to resume. | [Connect](20-kafka-connect-architecture-and-development.md) |
| **Tombstone** | Keyed record with a null value, commonly used to delete a key from a compacted state view. | [Storage](13-log-segments-retention-and-compaction.md) |
| **Topic** | Named stream consisting of one or more partitions and their policies. | [Events](02-events-topics-partitions-keys-offsets.md) |
| **Transaction** | Kafka protocol that can atomically commit records across partitions and optionally consumed group offsets. | [Guarantees](15-delivery-guarantees-idempotence-and-transactions.md) |

## S–Z

| Term | Definition | Chapter |
| --- | --- | --- |
| **SASL** | Authentication framework/mechanisms used by clients and brokers. | [Security](25-security-tls-sasl-acls.md) |
| **Schema / data contract** | Application-owned rules for encoding, versioning, and interpreting event bytes. | [Events](02-events-topics-partitions-keys-offsets.md) |
| **Serde** | Paired serializer/deserializer abstraction used by Kafka Streams and other APIs. | [Streams](17-kafka-streams-model.md) |
| **Share acknowledgement** | Per-record outcome reported by a Share Consumer, distinct from a classic group's next-offset commit. | [Share groups](09-share-groups.md) |
| **Share Consumer / share group** | Client and coordinated group that acquire records with per-record acknowledgement rather than exclusive partition assignment. | [Share groups](09-share-groups.md) |
| **Sink connector/task** | Connect plugin that consumes Kafka records and writes them to an external system. | [Connect](20-kafka-connect-architecture-and-development.md) |
| **Single Message Transform (SMT)** | Connect record-local transformation applied to each record in a configured chain. | [Connect](20-kafka-connect-architecture-and-development.md) |
| **Source connector/task** | Connect plugin that reads an external system and publishes records to Kafka with source offsets. | [Connect](20-kafka-connect-architecture-and-development.md) |
| **Stream** | In Kafka Streams, a sequence of events represented by `KStream`. | [Streams](17-kafka-streams-model.md) |
| **Stream task** | Unit of Kafka Streams processing assigned work over input partitions. | [Streams](17-kafka-streams-model.md) |
| **Stream-table join** | Join where an incoming stream record is matched to current keyed table state. | [Streams](17-kafka-streams-model.md) |
| **Table** | In Kafka Streams, keyed state/changelog represented by `KTable`. | [Streams](17-kafka-streams-model.md) |
| **Task (Connect)** | Unit that performs source/sink data movement under a Connect worker. | [Connect](20-kafka-connect-architecture-and-development.md) |
| **TLS** | Transport encryption and peer authentication mechanism for configured connections. | [Security](25-security-tls-sasl-acls.md) |
| **Transaction coordinator** | Broker-side service tracking transactional producer state and transaction completion. | [Guarantees](15-delivery-guarantees-idempotence-and-transactions.md) |
| **Transaction marker** | Control record written to participating partition logs to indicate transactional commit or abort state. | [Coordinators](16-coordinators-and-internal-state.md) |
| **Transactional ID** | Producer identity used to support transaction recovery and fencing across producer instances. | [Guarantees](15-delivery-guarantees-idempotence-and-transactions.md) |
| **Topology (Streams)** | Deterministic processing graph of sources, processors, state stores, and sinks. | [Streams](17-kafka-streams-model.md) |
| **Tombstone** | Keyed record with null value, distinct from empty bytes or textual `"null"`. | [Storage](13-log-segments-retention-and-compaction.md) |
| **Last stable offset (LSO)** | Transaction-aware read boundary for committed-only consumers. | [Replication](12-replication-isr-and-high-watermark.md) |
| **Window** | Event-time or processing-time interval used to group stream records for stateful operations. | [Streams](17-kafka-streams-model.md) |
| **Worker (Connect)** | Connect process that loads plugins and manages connector/task execution. | [Connect](20-kafka-connect-architecture-and-development.md) |
| **`read_committed`** | Consumer isolation mode that hides aborted transactional records and respects the last stable offset. | [Guarantees](15-delivery-guarantees-idempotence-and-transactions.md) |
| **`read_uncommitted`** | Consumer isolation mode that can expose transactional records before transaction outcome is committed. | [Guarantees](15-delivery-guarantees-idempotence-and-transactions.md) |
| **`auto.offset.reset`** | Consumer policy used when no valid committed position exists or a position is out of range; does not overwrite a valid commit. | [Consumers](08-consumers-groups-offsets-and-rebalances.md) |
| **`max.poll.interval.ms`** | Consumer liveness bound on time between poll calls under applicable group behavior. | [Consumers](08-consumers-groups-offsets-and-rebalances.md) |

## Keep these numbers and concepts apart

| Value | Owner | Meaning |
| --- | --- | --- |
| Record offset | Partition log | Position of a record in one partition. |
| Consumer position | Consumer instance | Next position this running consumer expects to return. |
| Committed group offset | Group coordinator | Restart position saved for a group and partition. |
| LEO | Replica | End of one replica's local log. |
| HW | Partition replication state | Replicated visibility/acknowledgement boundary. |
| LSO | Transactional log visibility | Upper visibility boundary for `read_committed`. |
| Segment file position | Storage | Physical location reached through indexes and log reads. |

For the first-principles reading order, return to the [book index](README.md).

## Protocol, configuration, and operations terms

| Term | Definition | Chapter |
| --- | --- | --- |
| **API key / API version** | Protocol identifier and version selecting a broker request/response schema and behavior. | [Protocol](10-protocol-and-record-format.md) |
| **Application API** | Public client/framework programming contract, such as `Producer` or `Admin`. | [APIs](22-admin-api-and-cluster-operations.md) |
| **Broker request frame** | Length-prefixed TCP payload containing a versioned request header and API body. | [Protocol](10-protocol-and-record-format.md) |
| **Configuration scope** | Component or resource that owns and parses a property. | [Configuration](24-configuration-model.md) |
| **Correlation ID** | Request token echoed by a response for asynchronous request matching. | [Protocol](10-protocol-and-record-format.md) |
| **Dynamic broker configuration** | A supported broker value updated without restarting; not all settings permit this. | [Configuration](24-configuration-model.md) |
| **Eligible Leader Replica (ELR)** | Controller-tracked replica eligible for particular leader recovery cases; does not relax minimum ISR. | [Operations](27-operating-and-recovering-clusters.md) |
| **Feature level** | Cluster capability level finalized independently of a client property or binary version. | [Compatibility](03-quickstart-and-first-java-round-trip.md) |
| **KRaft metadata version** | Version governing KRaft metadata compatibility and record format constraints. | [Compatibility](03-quickstart-and-first-java-round-trip.md) |
| **Local retention** | How long/how much data remains on broker-local storage when tiered storage is used. | [Operations](27-operating-and-recovering-clusters.md) |
| **Metadata bootstrap** | Initial cluster discovery using one or more bootstrap addresses. | [Protocol](10-protocol-and-record-format.md) |
| **MirrorMaker 2 checkpoint** | A translated consumer-progress marker used in cross-cluster recovery; not an automatic failover. | [Operations](27-operating-and-recovering-clusters.md) |
| **Protocol API** | Versioned broker request/response operation, distinct from a Java method. | [Protocol](10-protocol-and-record-format.md) |
| **Remote copy lag** | Delay/threshold behavior associated with making closed segments eligible for remote copying. | [Operations](27-operating-and-recovering-clusters.md) |
| **Tagged field** | Extensible field representation used by flexible protocol versions. | [Protocol](10-protocol-and-record-format.md) |
| **Topic override** | Resource-specific topic value taking precedence over the applicable broker default. | [Configuration](24-configuration-model.md) |
