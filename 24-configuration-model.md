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

# 24. Configuration: scope, parsing, and effective behavior

Kafka has no single global configuration namespace. A property has meaning only to the component or resource that parses it. A broker setting, a producer setting, a topic override, and a Connect connector property can have similar names but different owners, defaults, validation, and lifecycles.

**What you will learn**

- How configuration scope determines which component parses and enforces a setting.
- How defaults, validators, and overrides produce effective runtime behavior.
- How to trace a setting such as segment size to its use in an order log.

## Start with the owner, not the property name

```mermaid
flowchart TD
  Raw["Raw configuration input"] --> Scope{"Which component or resource?"}
  Scope -->|Broker process| Broker["Startup config / dynamic broker update"]
  Scope -->|Topic or group| Resource["Admin resource config"]
  Scope -->|Java client| Client["Producer / Consumer / Admin constructor"]
  Scope -->|Framework| Framework["Connect worker or connector / Streams app"]
  Scope -->|JVM| System["System property or JVM option"]
  Broker --> Parse["Parse, validate, resolve defaults"]
  Resource --> Parse
  Client --> Parse
  Framework --> Parse
  System --> Parse
  Parse --> Effective["Effective runtime value"]
  Effective --> Test["Verify consumer and behavior in this release"]
```

## Configuration families at a glance

| Scope | Examples | What the scope controls |
| --- | --- | --- |
| Broker startup | `process.roles`, `node.id`, listeners, log directories | Node role, network endpoints, storage, and server defaults |
| Dynamic broker resource | Supported broker settings | Runtime updates for settings explicitly marked reconfigurable |
| Topic | `retention.ms`, `cleanup.policy`, `min.insync.replicas` | Per-topic log behavior, with broker defaults where no topic override exists |
| Consumer group | Consumer/share/Streams group settings | Coordinator-managed group behavior and supported per-group overrides |
| Producer client | `acks`, `linger.ms`, compression, serializers | One producer instance's send behavior |
| Consumer client | `group.id`, deserializers, polling and fetch controls | One consumer instance's group and read behavior |
| Share Consumer client | Share group, acknowledgement, fetch controls | Record acquisition and outcome handling for a share consumer |
| Admin client | Timeouts, bootstrap, security | One administrative client instance |
| Kafka Connect | Worker, connector, task, plugin properties | Integration runtime, external connector, and task behavior |
| Kafka Streams | `application.id`, processing and state settings | Topology runtime and its derived internal clients |
| MirrorMaker 2 | Cluster aliases, flows, topic/group filters | Cross-cluster replication connectors |
| Tiered storage | Broker provider and topic remote-storage settings | Remote segment lifecycle and local/remote retention |
| JVM process | `-D` properties and JVM flags | Process-wide settings read by the JVM or a component |
| Configuration provider | External references resolved at runtime | Sourcing values from approved external configuration stores |

The table names the major families, not every setting. An individual setting needs three answers: who defines it, who parses it, and which runtime path consumes its effective value. A familiar name is not proof that the value is recognized by a component.

## Definition, parsing, and use

Many Java Kafka components define settings with `ConfigDef`: a name, type, default or required-value marker, validator, importance, and documentation. Parsing converts raw strings or objects to typed values and applies validation. Runtime classes then read the parsed value. A documentation table entry alone does not prove which runtime path consumes the setting.

For example, the meaning of `retention.ms` is different from the producer's `delivery.timeout.ms`. Topic retention concerns eligible log deletion; producer delivery timeout bounds a client send attempt. Setting the former on a producer has no effect on a topic's log cleanup.

The class names identify useful source boundaries in this checkout: `AbstractConfig` parses many Java client properties; `KafkaConfig` and `DynamicBrokerConfig` assemble broker startup and supported runtime updates; `LogConfig` resolves broker and topic log settings; `GroupConfig` defines supported group overrides; and `WorkerConfig` / `StreamsConfig` handle framework-specific scopes. A configuration class can accept a property without every runtime class consuming it in every mode, so trace the effective value to its use.

To investigate any property:

1. Identify its scope and the class/tool that accepts it.
2. Read the default, valid range, deprecation, and validation rules for the exact Kafka release.
3. Trace parsing and aliases/prefix behavior to the effective value.
4. Find the runtime consumer and determine whether it is static, dynamic, per-resource, inherited, or client-local.
5. Check tests that assert default, invalid-value, update, and observable behavior.

## Effective values and precedence

Precedence is specific to the configuration family. Examples:

- For a topic property, an explicit topic override normally takes precedence over the broker's default for that topic.
- For dynamically updateable broker properties, the effective value can depend on a per-broker override, cluster-wide dynamic default, static startup value, and built-in default.
- For group settings, a supported group-level override operates within coordinator/broker bounds.
- For a client property, that producer or consumer's parsed value does not change the broker's setting.
- Connect's worker, connector, and task configurations have separate ownership and transformation paths.

Do not assume every setting can be changed without restart. Broker configurations explicitly distinguish read-only and dynamically updateable settings; even a dynamic update can invoke reconfiguration and may have partial resource outcomes. Validate and describe the effective resource state after applying a change.

### Worked trace: segment size to a log roll

The broker's `log.segment.bytes` provides a default while the topic-level key is `segment.bytes`. `LogConfig` resolves the effective topic log configuration; when a leader append occurs, `UnifiedLog` evaluates whether to roll and `LogSegment` checks relevant size/time/index conditions. A configured byte threshold is one roll condition, not a promise that every append creates a new file. That distinction connects a setting to the actual storage lifecycle in [chapter 13](13-log-segments-retention-and-compaction.md).

## Example: an order topic's retention policy

Use the Java Admin API to set one topic property deliberately rather than rewriting the whole config:

```java
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;

public final class OrdersTopicConfig {
    public static void main(String[] args) throws Exception {
        Properties properties = new Properties();
        properties.put("bootstrap.servers", "broker-1:9092");
        // Add the deployment's security settings from a secret provider.

        ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "order-events");
        AlterConfigOp retention = new AlterConfigOp(
            new ConfigEntry(TopicConfig.RETENTION_MS_CONFIG, "604800000"),
            AlterConfigOp.OpType.SET);

        try (Admin admin = Admin.create(properties)) {
            // Change only this topic's override; do not replace all topic configs.
            admin.incrementalAlterConfigs(Map.of(resource, List.of(retention)))
                .all().get(30, TimeUnit.SECONDS);
        }
    }
}
```

This example's caller creates and closes the `Admin` client with reachable bootstrap servers and required security properties. It changes a topic-level override; it does not create the topic, modify the broker's default, or promise that records expire at an exact wall-clock instant. Retention works at segment granularity and runs asynchronously. To remove an override and return to the broker-derived value, use the resource API's `DELETE` operation, then describe the effective configuration. See [storage and retention](13-log-segments-retention-and-compaction.md) and [Admin operations](22-admin-api-and-cluster-operations.md).

## Dynamic values and external configuration

Dynamic broker configuration is limited to settings designed for live reconfiguration. Plan the affected brokers, understand whether an update is per-broker or cluster-wide, inspect existing overrides, and define what rollback means before applying it. A request timing out means the caller stopped waiting; it does not prove the broker rejected the update.

Configuration providers resolve references through component-specific code. A value reference is not automatically expanded by every Kafka client or framework. Restrict provider access to approved paths/keys, protect both the external source and resolved value, and avoid logging credentials. JVM `-D` options are a separate process-wide mechanism and are not ordinary `ConfigDef` properties.

## Common configuration mistakes

- Copying a default from a different Kafka version.
- Supplying a client setting to a broker or vice versa.
- Assuming a topic setting changes all topics or changes a broker default.
- Assuming every broker property supports dynamic updates.
- Treating a request timeout as proof a configuration mutation did not apply.
- Changing retention without checking segment granularity, replay needs, and storage.
- Using a provider reference without confirming that the component resolves it.
- Writing credentials or private keys into examples, logs, images, or source control.

```mermaid
sequenceDiagram
  participant Op as Operator
  participant Admin as Admin client
  participant Broker as Broker config manager
  participant Topic as order-events topic
  Op->>Admin: Alter topic segment.bytes
  Admin->>Broker: AlterConfigs request
  Broker->>Broker: Parse, validate, and apply supported update
  Broker->>Topic: Build effective LogConfig
  Topic-->>Broker: Append path reads effective setting
  Broker-->>Admin: Per-resource result
```

## Key terms in this chapter

| Term | Meaning | First deep treatment |
| --- | --- | --- |
| ConfigDef | Definition of configuration names, types, defaults, and validators. | Chapter 24 |
| Default | Value selected when the owning configuration does not receive an explicit value. | Chapter 24 |
| Dynamic configuration | A supported setting that can change without restarting the process. | Chapter 24 |
| Effective value | The setting value after parsing, defaults, and supported overrides are resolved. | Chapter 24 |

## Anti-patterns to watch out for

- Copying a property name into a different component's configuration. The owning parser determines whether it is accepted or used.
- Treating a documented default as a production recommendation. Defaults are versioned behavior, not workload sizing.
- Changing a topic setting without reading its broker default and override rules. Trace the effective value and inspect the result.

## Best practices

- Verify exact name, type, default, validator, scope, and dynamic-update support in the deployed release.
- Use configuration constants in Java when available.
- Apply bounded changes and describe the effective resource configuration afterward.

## Design checklist

- [ ] Which component owns and parses the setting?
- [ ] Does the value pass its type and range validation?
- [ ] Is it startup-only, dynamically alterable, or topic/group scoped?
- [ ] Has the effective value been verified after the change?

## Summary

Kafka configuration is distributed across clients, brokers, topics, groups, and frameworks. The effective value depends on the owning parser, validation, defaults, and overrides; a familiar property name does not establish its scope.

## Where to go next

For component-specific use, return to [producer](07-java-producers.md), [consumer groups](08-consumers-groups-offsets-and-rebalances.md), [Connect](20-kafka-connect-architecture-and-development.md), [Streams](17-kafka-streams-model.md), [security](25-security-tls-sasl-acls.md), and [operations](27-operating-and-recovering-clusters.md). This chapter is a lifecycle model and category map, not a transcription of every configuration key and default.
