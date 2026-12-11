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

# Kafka from the Ground Up

This book teaches Apache Kafka through two recurring systems: a financial platform for payment events, fraud decisions, trading, and audit; and a retail platform for orders, inventory, pricing, routing, and recommendations. It begins with the need for event streaming, follows records through clients, brokers, storage, and coordinators, then builds up to system design and operations.

The chapters reflect Kafka 4.4.1-SNAPSHOT source behavior where explicitly stated. API contracts and configuration defaults evolve; use the reference and verification notes in [Chapter 39](39-module-and-package-map.md) and [Appendix A](appendix-a-configuration-reference.md) before applying release-specific guidance.

## Reading map

| Chapter | Subject |
| --- | --- |
| [01](01-why-kafka-and-event-streaming.md) | Why Kafka and event streaming |
| [02](02-events-topics-partitions-keys-offsets.md) | Events, topics, partitions, keys, and offsets |
| [03](03-quickstart-and-first-java-round-trip.md) | Quickstart and first Java round trip |
| [04](04-architecture-brokers-and-request-path.md) | Architecture: brokers, controllers, and request path |
| [05](05-kraft-metadata-as-a-log.md) | KRaft and the metadata log |
| [06](06-zookeeper-to-kraft-migration.md) | ZooKeeper-to-KRaft migration |
| [07](07-java-producers.md) | Java producers |
| [08](08-consumers-groups-offsets-and-rebalances.md) | Consumers, groups, offsets, and rebalances |
| [09](09-share-groups.md) | Share groups |
| [10](10-protocol-and-record-format.md) | Protocol and record format |
| [11](11-serialization-schemas-and-data-contracts.md) | Serialization, schemas, and data contracts |
| [12](12-replication-isr-and-high-watermark.md) | Replication, ISR, and high watermark |
| [13](13-log-segments-retention-and-compaction.md) | Log segments, retention, and compaction |
| [14](14-tiered-storage.md) | Tiered storage |
| [15](15-delivery-guarantees-idempotence-and-transactions.md) | Delivery guarantees, idempotence, and transactions |
| [16](16-coordinators-and-internal-state.md) | Coordinators and internal state |
| [17](17-kafka-streams-model.md) | Kafka Streams model |
| [18](18-streams-dsl-processor-api-and-testing.md) | Streams DSL, Processor API, and testing |
| [19](19-streams-operations-rebalance-and-upgrades.md) | Streams operations, rebalances, and upgrades |
| [20](20-kafka-connect-architecture-and-development.md) | Kafka Connect architecture and development |
| [21](21-connect-operations-and-mirrormaker2.md) | Connect operations and MirrorMaker 2 |
| [22](22-admin-api-and-cluster-operations.md) | Admin API and cluster operations |
| [23](23-cli-tools-reference.md) | Command-line tools reference |
| [24](24-configuration-model.md) | Configuration scope and effective behavior |
| [25](25-security-tls-sasl-acls.md) | Security: TLS, SASL, and ACLs |
| [26](26-quotas-and-multi-tenancy.md) | Quotas and multi-tenancy |
| [27](27-operating-and-recovering-clusters.md) | Operating and recovering clusters |
| [28](28-sizing-capacity-and-performance.md) | Sizing, capacity, and performance |
| [29](29-deployment-kubernetes-and-multi-datacenter.md) | Deployment, Kubernetes, and multi-datacenter |
| [30](30-monitoring-metrics-and-alerting.md) | Monitoring, metrics, and alerting |
| [31](31-spring-kafka-in-production.md) | Spring Kafka in production |
| [32](32-financial-systems-by-design.md) | Financial systems by design |
| [33](33-retail-systems-by-design.md) | Retail systems by design |
| [34](34-design-patterns-playbook.md) | Design patterns playbook |
| [35](35-extending-kafka.md) | Extending Kafka |
| [36](36-testing-kafka-systems.md) | Testing Kafka systems |
| [37](37-troubleshooting-antipatterns-and-emergencies.md) | Troubleshooting and emergency procedures |
| [38](38-reading-kafka-source.md) | Reading Kafka from source |
| [39](39-module-and-package-map.md) | Module and package map |
| [Appendix A](appendix-a-configuration-reference.md) | Configuration reference |
| [Appendix B](appendix-b-glossary.md) | Glossary |
| [Appendix C](appendix-c-concept-index.md) | Concept index |
| [Appendix D](appendix-d-coverage-and-scope.md) | Documentation crosswalk and evidence boundaries |

## Suggested learning paths

**Follow one payment event:** Chapters 1–2 establish the event model; Chapters 7, 12–16 follow production, replication, storage, consumption, and transactional outcomes; Chapters 32 and 34 apply those mechanisms to finance.

**Build a retail projection:** Chapters 2, 7–8, and 11 establish keys, records, producers, consumers, and contracts; Chapters 17–19 cover Streams; Chapters 20–21 cover integration; Chapter 33 applies the concepts to inventory, pricing, routing, and recommendations.

**Operate a cluster:** Chapters 3–6 cover startup, architecture, and KRaft; Chapters 22–30 cover Admin, CLI, configuration, security, quotas, recovery, capacity, deployment, and monitoring.

**Find a term or implementation concept:** Start with [Appendix B](appendix-b-glossary.md), follow the [concept index](appendix-c-concept-index.md), then consult [Chapter 38](38-reading-kafka-source.md) for a disciplined method of tracing behavior through source and tests. [Appendix D](appendix-d-coverage-and-scope.md) maps the book's subject coverage and states its evidence limits.

## Use-case vocabulary

Finance topics include `payment-events` keyed by `paymentId`, `fraud-signals` by `accountId`, `ledger-postings` by `ledgerAccountId`, `trade-orders` by `orderId`, `trade-executions` and compacted `market-prices` by `instrumentId`, and long-retained `compliance-audit` by `entityId`.

Retail topics include `order-events` by `orderId`, `inventory-movements` and compacted `inventory-levels` by `sku|warehouseId`, `price-updates` by `sku`, `customer-activity` and `product-recommendations` by `customerId`, and `order-routing-decisions` and `shipment-events` by `orderId`.

Monetary examples use integer minor units or explicit decimal types, never binary floating point. Examples that cross a database or external-service boundary identify the need for idempotency, an outbox, or another explicit coordination pattern.

## Scope and standalone use

All book links are relative and remain inside this folder. Source type and package names appear as explanatory text, not as dependencies on external paths. The book explains core mechanisms and selected configuration, API, and operational workflows; it does not enumerate every class, overload, error path, or possible configuration combination. [Appendix D](appendix-d-coverage-and-scope.md) maps documentation subjects to chapters without claiming exhaustive source semantics. Diagrams simplify concurrent and release-specific behavior. Treat implementation class names as navigation aids, not stable application APIs.
