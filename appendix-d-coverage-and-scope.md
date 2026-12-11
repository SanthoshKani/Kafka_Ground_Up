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

# Appendix D. Coverage map and evidence boundaries

This appendix makes the book's subject coverage and limits explicit. It is an index into this folder, not a claim that every Kafka class, method, protocol field, configuration combination, error path, or test has been explained. The chapters are written against Apache Kafka `4.4.1-SNAPSHOT`; release-sensitive behavior must be checked against the exact release being used.

## How to use this map

The chapters follow one event from its business meaning through a Java client, the Kafka data path, storage and coordination, and finally the operational and business boundaries. The recurring examples use payment/fraud/trading and retail/order/inventory/pricing systems. Chapter numbers in the tables below are links to the complete treatment in this book.

```mermaid
flowchart LR
  Need["Business need"] --> Model["Event, key, topic, partition"]
  Model --> Client["Producer / consumer / API"]
  Client --> Broker["Protocol, broker, replication"]
  Broker --> Store["Log, retention, compaction"]
  Store --> Framework["Streams / Connect"]
  Framework --> Effect["Ledger / inventory / pricing effect"]
  Effect --> Operate["Security, monitoring, recovery"]
  Operate --> Need
```

## Apache Kafka documentation subject map

| Subject area | Where this book covers it |
| --- | --- |
| Why event streaming, Kafka's use cases, and the first concepts | [Chapter 1](01-why-kafka-and-event-streaming.md), [Chapter 2](02-events-topics-partitions-keys-offsets.md), [Chapter 32](32-financial-systems-by-design.md), [Chapter 33](33-retail-systems-by-design.md) |
| Local startup, Java client round trip, and compatibility decisions | [Chapter 3](03-quickstart-and-first-java-round-trip.md), [Chapter 6](06-zookeeper-to-kraft-migration.md), [Chapter 29](29-deployment-kubernetes-and-multi-datacenter.md) |
| Producer, consumer, share consumer, Streams, Connect, and Admin APIs | [Chapters 7–9](07-java-producers.md), [Chapters 17–22](17-kafka-streams-model.md) |
| Configuration and representative defaults | [Chapter 24](24-configuration-model.md), [Appendix A](appendix-a-configuration-reference.md) |
| Design rationale, data model, protocol, and delivery boundaries | [Chapters 1–2](01-why-kafka-and-event-streaming.md), [Chapter 10](10-protocol-and-record-format.md), [Chapter 12](12-replication-isr-and-high-watermark.md), [Chapter 15](15-delivery-guarantees-idempotence-and-transactions.md), [Chapter 34](34-design-patterns-playbook.md) |
| Broker request handling, metadata, records, replication, logs, and coordinators | [Chapters 4–5](04-architecture-brokers-and-request-path.md), [Chapters 10–16](10-protocol-and-record-format.md), [Chapter 38](38-reading-kafka-source.md), [Chapter 39](39-module-and-package-map.md) |
| KRaft operation, migration, cluster administration, storage, and recovery | [Chapters 5–6](05-kraft-metadata-as-a-log.md), [Chapters 13–16](13-log-segments-retention-and-compaction.md), [Chapters 22–30](22-admin-api-and-cluster-operations.md) |
| Authentication, encryption, authorization, quotas, and isolation | [Chapters 25–26](25-security-tls-sasl-acls.md) |
| Kafka Connect development, operations, and cross-cluster replication | [Chapters 20–21](20-kafka-connect-architecture-and-development.md) |
| Kafka Streams topology, state, testing, operations, and upgrades | [Chapters 17–19](17-kafka-streams-model.md), [Chapter 36](36-testing-kafka-systems.md) |
| Plain-language concepts, terminology, and use cases | [Chapters 1–2](01-why-kafka-and-event-streaming.md), [Appendix B](appendix-b-glossary.md), [Appendix C](appendix-c-concept-index.md) |
| Testing, extension points, source navigation, and design patterns | [Chapters 34–39](34-design-patterns-playbook.md), [Appendix B](appendix-b-glossary.md) |

This subject map includes the main public documentation categories without requiring any external page to understand the chapters. Spring Kafka is an ecosystem integration rather than a broker subsystem; [Chapter 31](31-spring-kafka-in-production.md) labels that boundary and treats its examples as application integration patterns.

## Source-guided topic map

| Source-guided topic | Book treatment |
| --- | --- |
| Core vocabulary, system purpose, and repository architecture | [Chapters 1–4](01-why-kafka-and-event-streaming.md), [Chapters 38–39](38-reading-kafka-source.md) |
| Java clients, generated protocol, and wire behavior | [Chapters 3](03-quickstart-and-first-java-round-trip.md), [Chapters 7–11](07-java-producers.md), [Chapter 22](22-admin-api-and-cluster-operations.md), [Chapter 38](38-reading-kafka-source.md) |
| KRaft, controller metadata, broker requests, and cluster state | [Chapters 4–6](04-architecture-brokers-and-request-path.md), [Chapter 16](16-coordinators-and-internal-state.md) |
| Partitions, replication, persistence, segment indexes, and consumer positions | [Chapters 2](02-events-topics-partitions-keys-offsets.md), [Chapters 10](10-protocol-and-record-format.md), [Chapters 12–16](12-replication-isr-and-high-watermark.md) |
| Classic and KIP-848 group coordination, server assignors, Share Consumer, transactions, and offsets | [Chapters 8–9](08-consumers-groups-offsets-and-rebalances.md), [Chapters 15–16](15-delivery-guarantees-idempotence-and-transactions.md), [Chapter 35](35-extending-kafka.md) |
| Streams, Connect, data contracts, and administrative APIs | [Chapters 11](11-serialization-schemas-and-data-contracts.md), [Chapters 17–22](17-kafka-streams-model.md) |
| Configuration, security, operations, data paths, and recovery | [Chapters 24–30](24-configuration-model.md) |
| Test scope, source tracing, and module boundaries | [Chapters 36–39](36-testing-kafka-systems.md) |

These are concept-level mappings. In particular, a module name or type name is not a semantic explanation of every declaration in that module. The source-reading method in [Chapter 38](38-reading-kafka-source.md) explains how to follow a claim from public contract through implementation and a test that can observe it.

## Field-guide concept map

The following concepts from a broader Kafka field-guide outline are incorporated into the chapters here. Older, version-specific configuration instructions are not treated as timeless; the current release baseline and verification limits above apply.

| Concept | Where it is treated |
| --- | --- |
| Event streaming and Kafka's role | [Chapter 1](01-why-kafka-and-event-streaming.md) |
| Architecture, protocol path, and runtime modules | [Chapters 4–5](04-architecture-brokers-and-request-path.md), [Chapters 10](10-protocol-and-record-format.md), [Chapter 39](39-module-and-package-map.md) |
| Topics, partitions, replication, ISR, and leadership | [Chapters 2](02-events-topics-partitions-keys-offsets.md), [Chapter 12](12-replication-isr-and-high-watermark.md) |
| Storage engine, record batches, indexes, retention, compaction, and tiered storage | [Chapters 10](10-protocol-and-record-format.md), [Chapters 13–14](13-log-segments-retention-and-compaction.md) |
| Producer internals, keys, batching, retries, and acknowledgements | [Chapter 7](07-java-producers.md), [Chapter 15](15-delivery-guarantees-idempotence-and-transactions.md) |
| Consumer groups, classic and KIP-848 protocols, polling, assignment, rebalances, offsets, and lag | [Chapter 8](08-consumers-groups-offsets-and-rebalances.md) |
| Delivery guarantees, idempotence, transactions, and external-effect limits | [Chapter 15](15-delivery-guarantees-idempotence-and-transactions.md), [Chapter 32](32-financial-systems-by-design.md), [Chapter 34](34-design-patterns-playbook.md) |
| Share groups and record-level acknowledgements | [Chapter 9](09-share-groups.md), [Chapter 16](16-coordinators-and-internal-state.md) |
| KRaft quorum, metadata, and failure boundaries | [Chapter 5](05-kraft-metadata-as-a-log.md) |
| ZooKeeper-to-KRaft migration concepts | [Chapter 6](06-zookeeper-to-kraft-migration.md) |
| Streams DSL, state, joins, windows, Processor API, and tests | [Chapters 17–19](17-kafka-streams-model.md), [Chapter 36](36-testing-kafka-systems.md) |
| Connect workers, tasks, SMTs, error handling, and MirrorMaker 2 | [Chapters 20–21](20-kafka-connect-architecture-and-development.md) |
| Spring Kafka application integration | [Chapter 31](31-spring-kafka-in-production.md) |
| TLS, SASL, ACLs, credentials, quotas, and multi-tenancy | [Chapters 25–26](25-security-tls-sasl-acls.md) |
| Admin API and cluster-management workflows | [Chapter 22](22-admin-api-and-cluster-operations.md) |
| Command-line operation and tool/API relationships | [Chapter 23](23-cli-tools-reference.md) |
| Performance investigation and capacity sizing | [Chapters 28–30](28-sizing-capacity-and-performance.md) |
| Deployment, Kubernetes, racks, and multi-datacenter design | [Chapter 29](29-deployment-kubernetes-and-multi-datacenter.md) |
| Monitoring, alerting, and operational runbooks | [Chapters 27](27-operating-and-recovering-clusters.md), [Chapter 30](30-monitoring-metrics-and-alerting.md) |
| Supported extensions and plugin lifecycle, including `ConsumerGroupPartitionAssignor`, `CreateTopicPolicy`, `KafkaPrincipalBuilder`, `MetricsReporter`, and `RemoteStorageManager` | [Chapter 35](35-extending-kafka.md) |
| Testing, failure drills, and evidence boundaries | [Chapters 36–38](36-testing-kafka-systems.md) |
| Troubleshooting and emergency decisions | [Chapter 37](37-troubleshooting-antipatterns-and-emergencies.md) |
| Finance and retail case studies | [Chapters 32–33](32-financial-systems-by-design.md) |
| Outbox, inbox, retry/DLQ, CQRS, sagas, and related patterns | [Chapter 34](34-design-patterns-playbook.md) |
| Configuration reference and glossary | [Appendices A–B](appendix-a-configuration-reference.md), [Appendix C](appendix-c-concept-index.md) |

Interactive widgets, calculator implementations, and editorial style guidance from other presentations are not Kafka runtime concepts, so this standalone book expresses the underlying formulas, trade-offs, and terminology as text, diagrams, tables, and examples rather than requiring those assets.

## What this book does not claim

Kafka is a large, evolving system. This book explains selected public contracts, important implementation paths, representative protocol and storage behavior, operational mechanisms, and use-case-driven designs. It is not a line-by-line transcription of the repository and does not claim that every source file, class, method overload, generated field, configuration property, test, failure branch, or platform recipe has been read and independently explained.

The distinction matters:

- A class or module index shows where names are declared; it does not prove that every declaration's behavior is understood.
- A configuration table lists representative settings; it is not every property, validator, dynamic-update rule, or runtime consumer.
- A Java snippet teaches an API or pattern. Some snippets omit application-owned domain types, imports, deployment security, or surrounding service lifecycle; compile and test against the target release before reuse.
- A passing example or test demonstrates only the behavior and environment it exercises. It does not establish every distributed failure guarantee.
- A Kafka transaction can coordinate Kafka records and offsets within its supported scope; it does not automatically include a database, payment provider, email service, or arbitrary HTTP call.

The book is standalone by design: links resolve within this folder, and the technical explanations do not require another local documentation tree. That editorial choice does not make versioned implementation details stable public APIs.

## A source-checking workflow for future edits

When Kafka or a deployment changes, update only the affected claim:

1. State the observable behavior, release, feature level, and configuration under discussion.
2. Read the public API or configuration contract, then trace the owning client, broker, coordinator, storage, or framework path.
3. Check protocol definitions or other non-code inputs when the behavior crosses a wire or persisted format.
4. Inspect a focused test that exercises the same success or failure condition.
5. Update the relevant chapter and this map if the subject boundary changed; keep code snippets and local links valid.

This process keeps an explanation bounded by evidence and makes the book maintainable without implying that one review can permanently cover all future source changes.
