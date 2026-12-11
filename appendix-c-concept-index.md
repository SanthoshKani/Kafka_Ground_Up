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

# Appendix C. Concept index

Use this index to find a concept's primary treatment. The glossary in [Appendix B](appendix-b-glossary.md) gives short definitions; the linked chapter provides context and examples.

## A–C

| Concept | Chapter |
| --- | --- |
| ACLs | [25. Security](25-security-tls-sasl-acls.md) |
| Acknowledgements and `acks` | [7. Producers](07-java-producers.md) |
| Admin API | [22. Admin operations](22-admin-api-and-cluster-operations.md) |
| At-least-once / at-most-once | [15. Delivery guarantees](15-delivery-guarantees-idempotence-and-transactions.md) |
| Broker | [4. Architecture](04-architecture-brokers-and-request-path.md) |
| Changelog topic | [17. Kafka Streams model](17-kafka-streams-model.md) |
| Client quotas | [26. Quotas](26-quotas-and-multi-tenancy.md) |
| Commit and committed offset | [8. Consumers](08-consumers-groups-offsets-and-rebalances.md) |
| Compaction | [13. Log and compaction](13-log-segments-retention-and-compaction.md) |
| Consumer | [8. Consumers](08-consumers-groups-offsets-and-rebalances.md) |
| Consumer group assignor | [8. Consumers](08-consumers-groups-offsets-and-rebalances.md), [35. Extensions](35-extending-kafka.md) |
| Consumer group | [8. Consumers](08-consumers-groups-offsets-and-rebalances.md) |
| Consumer group protocol (KIP-848) | [8. Consumers](08-consumers-groups-offsets-and-rebalances.md) |
| Consumer lag | [8. Consumers](08-consumers-groups-offsets-and-rebalances.md) |
| Controller quorum | [5. KRaft](05-kraft-metadata-as-a-log.md) |
| Coordinator | [16. Coordinators](16-coordinators-and-internal-state.md) |
| Create-topic policy | [35. Extensions](35-extending-kafka.md) |

## D–L

| Concept | Chapter |
| --- | --- |
| Dead-letter topic | [21. Connect operations](21-connect-operations-and-mirrormaker2.md) |
| Delivery timeout | [7. Producers](07-java-producers.md) |
| Event | [1. Event streaming](01-why-kafka-and-event-streaming.md) |
| Event contract | [11. Serialization and schemas](11-serialization-schemas-and-data-contracts.md) |
| Event sourcing | [34. Design patterns](34-design-patterns-playbook.md) |
| High watermark | [12. Replication](12-replication-isr-and-high-watermark.md) |
| Idempotence | [15. Delivery guarantees](15-delivery-guarantees-idempotence-and-transactions.md) |
| ISR | [12. Replication](12-replication-isr-and-high-watermark.md) |
| KRaft | [5. KRaft](05-kraft-metadata-as-a-log.md) |
| Key and partitioning | [2. Core data model](02-events-topics-partitions-keys-offsets.md) |
| Kafka Connect | [20. Connect architecture](20-kafka-connect-architecture-and-development.md) |
| Kafka Streams | [17. Streams model](17-kafka-streams-model.md) |
| Lag | [8. Consumers](08-consumers-groups-offsets-and-rebalances.md), [30. Monitoring](30-monitoring-metrics-and-alerting.md) |
| Listener and advertised listener | [4. Architecture](04-architecture-brokers-and-request-path.md) |
| Log segment | [13. Log and retention](13-log-segments-retention-and-compaction.md) |
| Metrics reporter | [35. Extensions](35-extending-kafka.md) |

## M–Z

| Concept | Chapter |
| --- | --- |
| MirrorMaker 2 | [21. Connect operations](21-connect-operations-and-mirrormaker2.md) |
| Offset | [2. Core data model](02-events-topics-partitions-keys-offsets.md) |
| Partition | [2. Core data model](02-events-topics-partitions-keys-offsets.md) |
| Producer | [7. Producers](07-java-producers.md) |
| Principal builder | [35. Extensions](35-extending-kafka.md) |
| Protocol and record batch | [10. Protocol](10-protocol-and-record-format.md) |
| Rebalance | [8. Consumers](08-consumers-groups-offsets-and-rebalances.md) |
| Record | [2. Core data model](02-events-topics-partitions-keys-offsets.md) |
| Remote storage manager | [35. Extensions](35-extending-kafka.md) |
| Retention | [13. Log and retention](13-log-segments-retention-and-compaction.md) |
| Share group | [9. Share groups](09-share-groups.md) |
| Serializer and Serde | [11. Serialization](11-serialization-schemas-and-data-contracts.md) |
| Tiered storage | [14. Tiered storage](14-tiered-storage.md) |
| Topic | [2. Core data model](02-events-topics-partitions-keys-offsets.md) |
| Transaction | [15. Delivery guarantees](15-delivery-guarantees-idempotence-and-transactions.md) |
| Tombstone | [13. Log and compaction](13-log-segments-retention-and-compaction.md) |
| Troubleshooting | [37. Troubleshooting](37-troubleshooting-antipatterns-and-emergencies.md) |

## Version and verification notes

The chapters were prepared against Apache Kafka 4.4.1-SNAPSHOT. Kafka evolves: public API signatures, defaults, feature gates, and implementation details can change between releases. To verify a claim for a deployment, check the exact configuration definition, inspect the public API signature, and read the focused test that exercises the behavior. An internal class name is a navigation aid, not a compatibility guarantee.

## Where to go next

Return to the [book index](README.md) or consult [Appendix B: Glossary](appendix-b-glossary.md).
