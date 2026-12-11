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

# Appendix A. Configuration reference

This is a compact reference to settings used in the book, not an exhaustive listing of Kafka's configuration surface. Defaults below were checked against the Kafka 4.4.1-SNAPSHOT source definitions. Client defaults apply to the Kafka client configuration unless an application overrides them. Broker and topic settings can be overridden dynamically or per topic where supported; check the deployed release before applying a value.

## Producer settings

| Name | Type | Source default | Meaning | Chapter |
| --- | --- | --- | --- | --- |
| `acks` | string | `all` | Required broker acknowledgement policy. | [7](07-java-producers.md) |
| `enable.idempotence` | boolean | `true` | Enables duplicate protection for producer retries. | [15](15-delivery-guarantees-idempotence-and-transactions.md) |
| `retries` | int | `2147483647` | Maximum retry count; delivery deadline still bounds delivery. | [7](07-java-producers.md) |
| `linger.ms` | long | `5` | Maximum batching delay before a batch is sent when not full. | [7](07-java-producers.md) |
| `delivery.timeout.ms` | int | `120000` | Upper delivery time bound, including batching and retries. | [7](07-java-producers.md) |

## Consumer settings

| Name | Type | Source default | Meaning | Chapter |
| --- | --- | --- | --- | --- |
| `enable.auto.commit` | boolean | `true` | Enables automatic offset commits for a group consumer. | [8](08-consumers-groups-offsets-and-rebalances.md) |
| `auto.offset.reset` | string | `latest` | Position used when no valid committed offset exists. | [8](08-consumers-groups-offsets-and-rebalances.md) |
| `max.poll.records` | int | `500` | Maximum records returned by a poll for the classic consumer. | [8](08-consumers-groups-offsets-and-rebalances.md) |
| `group.id` | string | none | Identifies a consumer group; required for group coordination. | [8](08-consumers-groups-offsets-and-rebalances.md) |
| `group.protocol` | string | `classic` | Selects the classic or KIP-848 consumer group protocol. | [8](08-consumers-groups-offsets-and-rebalances.md) |
| `group.remote.assignor` | string | Not set | Optional server-registered assignor name; applies only with `group.protocol=consumer`. | [8](08-consumers-groups-offsets-and-rebalances.md) |
| `partition.assignment.strategy` | list | `RangeAssignor`, `CooperativeStickyAssignor` | Client-side assignors for classic group coordination; unsupported with `group.protocol=consumer`. | [8](08-consumers-groups-offsets-and-rebalances.md) |
| `heartbeat.interval.ms` | int | `3000` | Classic-protocol client heartbeat interval; unsupported with `group.protocol=consumer`. | [8](08-consumers-groups-offsets-and-rebalances.md) |
| `session.timeout.ms` | int | `45000` | Classic-protocol client session timeout; unsupported with `group.protocol=consumer`. | [8](08-consumers-groups-offsets-and-rebalances.md) |
| `isolation.level` | string | `read_uncommitted` | Controls visibility of transactional records. | [15](15-delivery-guarantees-idempotence-and-transactions.md) |

## Broker and topic settings

| Name | Type | Source default | Meaning | Chapter |
| --- | --- | --- | --- | --- |
| `min.insync.replicas` | int | `1` | Minimum ISR size for `acks=all` writes to succeed. | [12](12-replication-isr-and-high-watermark.md) |
| `retention.ms` | long | `604800000` | Time-based topic retention default: seven days. | [13](13-log-segments-retention-and-compaction.md) |
| `segment.bytes` | int | `1073741824` | Log segment size before a roll is eligible. | [13](13-log-segments-retention-and-compaction.md) |
| `cleanup.policy` | list | `delete` | Default cleanup behavior; `compact` enables key compaction. | [13](13-log-segments-retention-and-compaction.md) |
| `local.retention.ms` | long | `-2` | Inherits overall retention when set to `-2`. | [14](14-tiered-storage.md) |
| `remote.storage.enable` | boolean | `false` | Enables remote storage for an eligible topic. | [14](14-tiered-storage.md) |
| `remote.log.storage.system.enable` | boolean | `false` | Enables remote-log services at broker startup. | [14](14-tiered-storage.md) |
| `create.topic.policy.class.name` | class | Not configured | Controller-loaded `CreateTopicPolicy` implementation for validating topic-creation requests. | [35](35-extending-kafka.md) |

## KRaft and group settings

| Name | Type | Default | Meaning | Chapter |
| --- | --- | --- | --- | --- |
| `process.roles` | list | No default; configure explicitly | Selects broker, controller, or combined role. | [5](05-kraft-metadata-as-a-log.md) |
| `node.id` | int | `-1` | Identifies a Kafka node; configure a valid unique ID. | [5](05-kraft-metadata-as-a-log.md) |
| `controller.listener.names` | list | No default | Names the controller communication listener(s). | [5](05-kraft-metadata-as-a-log.md) |
| `group.consumer.assignors` | list | `uniform`, `range` | Server-side assignors for consumer-protocol groups; first entry is the default when clients do not select one. | [8](08-consumers-groups-offsets-and-rebalances.md), [35](35-extending-kafka.md) |
| `group.consumer.heartbeat.interval.ms` | int | `5000` | Broker-side heartbeat interval for consumer-protocol groups. | [8](08-consumers-groups-offsets-and-rebalances.md) |
| `group.consumer.session.timeout.ms` | int | `45000` | Broker-side session timeout for consumer-protocol groups. | [8](08-consumers-groups-offsets-and-rebalances.md) |
| `group.share.record.lock.duration.ms` | int | `30000` | Broker-level default for a share-record acquisition lock; group config can override within configured bounds. | [9](09-share-groups.md) |
| `share.record.lock.duration.ms` | int | No group override by default | Per-share-group acquisition lock duration, bounded by broker settings. | [9](09-share-groups.md) |

The KRaft role and quorum settings are deployment-specific; provide explicit values in a cluster configuration rather than depending on empty defaults. Dynamic update support depends on the setting and cluster mode.

The consumer protocol also depends on the cluster's `group.version` feature level; this is a metadata feature gate, not a client configuration property.

## Application and integration settings

| Family | Representative settings | See chapter |
| --- | --- | --- |
| Kafka Streams | `application.id`, `bootstrap.servers`, `num.stream.threads`, `processing.guarantee` | [17](17-kafka-streams-model.md) |
| Kafka Connect | `bootstrap.servers`, `key.converter`, `value.converter`, `plugin.path` | [20](20-kafka-connect-architecture-and-development.md) |
| MirrorMaker 2 | `clusters`, `topics`, `replication.policy.class` | [21](21-connect-operations-and-mirrormaker2.md) |
| Security | `security.protocol`, `sasl.mechanism`, `ssl.truststore.location` | [25](25-security-tls-sasl-acls.md) |
| Quotas | `producer_byte_rate`, `consumer_byte_rate`, `request_percentage` | [26](26-quotas-and-multi-tenancy.md) |

The table gives names and their intended scope, not every default or validation rule. Configuration is parsed and validated by the owning component's `ConfigDef`; a property accepted by one component may be ignored or rejected by another.

## Version and verification note

Defaults are part of the versioned implementation, not timeless recommendations. Before a production change, verify the setting's type, default, validator, scope, and dynamic-update behavior in the source or release documentation for the exact Kafka version deployed.

