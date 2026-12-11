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

# 39. Module and package map

Kafka is a multi-module Gradle build with Java and Scala code, generated protocol classes, test fixtures, and component-specific integration suites. Following a behavior from a public API into the broker usually crosses several modules. This chapter is a navigation map, not a claim that every type or source line is explained in the book.

**What you will learn**

- Which major modules own clients, brokers, storage, metadata, coordinators, Streams, Connect, and tools.
- How the documentation topics map to this book's chapters.
- How to distinguish public APIs, internal implementation, and test-only support.

## Follow a record across module boundaries

```mermaid
flowchart LR
  App[Java application] --> Clients[clients]
  Clients --> Protocol[protocol messages and records]
  Protocol --> Net[server and core request path]
  Net --> Storage[storage and log]
  Net --> Coord[group, share, and transaction coordinators]
  Storage --> Replicas[replication and fetch]
  Clients --> Streams[Kafka Streams]
  Clients --> Connect[Kafka Connect]
  Tools[Admin and CLI tools] --> Net
```

The public Java client path begins in `clients`; broker request processing and control-plane state are implemented across `server`, `core`, `metadata`, `raft`, `storage`, and coordinator modules. Streams and Connect are applications/frameworks built on client APIs, not broker-side subsystems.

```mermaid
sequenceDiagram
  participant API as clients API
  participant Protocol as generator and protocol messages
  participant Broker as server and core
  participant State as storage, metadata, coordinator
  participant Test as focused test module
  API->>Protocol: Encode request and record batches
  Protocol->>Broker: Dispatch request to owning handler
  Broker->>State: Update partition or coordinator state
  Test->>API: Exercise public behavior
  Test->>State: Assert observable outcome
```

## Gradle module map

The project settings include these modules. Package roots are representative, not a full package inventory.

| Module | Main responsibility and representative package roots | Book |
| --- | --- | --- |
| `clients` | Producer, consumer, share consumer, Admin, protocol, records; `org.apache.kafka.clients`, `org.apache.kafka.common` | Chapters 2, 7–12, 15, 22 |
| `clients:clients-integration-tests` | Client integration tests against brokers | Chapter 36 |
| `core` | Broker and legacy Scala server paths; Scala packages include `kafka.server` and related server packages | Chapters 4–8, 12–16 |
| `server` | Java server services and networking; `org.apache.kafka.server`, `org.apache.kafka.network`, `org.apache.kafka.security` | Chapters 4–6, 12, 16, 25 |
| `server-common` | Shared server configuration, metadata, security, and lifecycle APIs; `org.apache.kafka.server`, `org.apache.kafka.common` | Chapters 5, 12, 24–27 |
| `metadata` | Metadata records, image, and controller; `org.apache.kafka.metadata`, `org.apache.kafka.image`, `org.apache.kafka.controller` | Chapters 5–6, 16 |
| `raft` | Raft client and snapshot machinery; `org.apache.kafka.raft`, `org.apache.kafka.snapshot` | Chapters 5–6 |
| `storage` | Log, indexes, replica storage, and remote log services; `org.apache.kafka.storage`, `org.apache.kafka.server` | Chapters 12–14 |
| `storage:api` | Remote storage extension interfaces; `org.apache.kafka.server.log.remote.storage` | Chapters 14, 35 |
| `group-coordinator` | Consumer and Streams group coordination; `org.apache.kafka.coordinator.group` | Chapters 8, 16–19 |
| `group-coordinator:group-coordinator-api` | Group coordinator extension and protocol-facing API types | Chapters 8, 16 |
| `share-coordinator` | Share-group durable coordination; `org.apache.kafka.coordinator.share` | Chapters 9, 16 |
| `transaction-coordinator` | Transaction state and coordinator; `org.apache.kafka.coordinator.transaction` | Chapters 15–16 |
| `coordinator-common` | Shared coordinator infrastructure; `org.apache.kafka.coordinator` | Chapter 16 |
| `streams` | Kafka Streams API and runtime; `org.apache.kafka.streams` | Chapters 17–19 |
| `streams:streams-scala` | Scala-facing Streams API | Chapters 17–19 |
| `streams:test-utils` | Streams testing utilities such as `TopologyTestDriver` | Chapters 18, 36 |
| `streams:examples` | Streams example applications | Chapters 17–19, 32–34 |
| `streams:integration-tests` | Streams runtime and broker integration tests | Chapters 19, 36 |
| `streams:upgrade-system-tests-0110`, `streams:upgrade-system-tests-10`, `streams:upgrade-system-tests-11`, `streams:upgrade-system-tests-20`–`28`, `streams:upgrade-system-tests-30`–`43` | Historical-version upgrade compatibility tests; the numeric suffix is the test line, not a general runtime module | Chapters 19, 36 |
| `connect:api` | Connector, task, record, converter, and context APIs; `org.apache.kafka.connect` | Chapter 20 |
| `connect:runtime` | Worker, herder, distributed assignment, and REST runtime; `org.apache.kafka.connect` | Chapters 20–21 |
| `connect:basic-auth-extension` | Basic-auth REST extension | Chapters 21, 25, 35 |
| `connect:file` | File source and sink connector | Chapters 20–21 |
| `connect:json` | JSON converter and Connect data encoding | Chapters 11, 20 |
| `connect:mirror` | MirrorMaker 2 connectors and orchestration | Chapter 21 |
| `connect:mirror-client` | MirrorMaker 2 client and replication utilities | Chapter 21 |
| `connect:transforms` | SMTs and predicates | Chapters 21, 35 |
| `connect:test-plugins` | Connector and task fixtures used for tests | Chapter 36 |
| `generator` | Protocol schema processing and generated message classes; `org.apache.kafka.message` | Chapter 10 |
| `tools` | Kafka command-line and administrative tools; `org.apache.kafka.tools` | Chapters 22–23 |
| `tools:tools-api` | Shared APIs used by command-line tools; `org.apache.kafka.tools` | Chapters 22–23 |
| `shell` | Kafka metadata shell; `org.apache.kafka.shell` | Chapters 22–23 |
| `examples` | Java client examples and demonstration programs | Chapters 3, 7–8, 32–34 |
| `trogdor` | Test and workload orchestration framework; `org.apache.kafka.trogdor` | Chapters 28, 36 |
| `jmh-benchmarks` | Microbenchmarks; `org.apache.kafka.jmh` | Chapter 28 |
| `test-common:test-common-util` | Shared test utilities; `org.apache.kafka.common` | Chapter 36 |
| `test-common:test-common-runtime` | Shared runtime test support; `org.apache.kafka.common` | Chapter 36 |
| `test-common:test-common-internal-api` | Internal API test support; `org.apache.kafka.common` | Chapters 36, 38 |

The Gradle build also includes nested integration and upgrade projects. A module name describes build organization, not necessarily a stable public Java package. Check the owning module's public API declarations before depending on an implementation type.

## Topic and documentation crosswalk

The learning path begins with the problem and public APIs, moves through the record's data path, then applies the mechanisms to end-to-end finance and retail systems. Use the rows below as a subject map; each topic is explained in this folder with the same payment and order examples rather than as an external prerequisite.

| Documentation subject | Chapters |
| --- | --- |
| Introduction, core concepts, messaging and analytics use cases | 1–2, 32–34 |
| Local quickstart, Java client round trip, compatibility, Docker, upgrades | 3, 6, 29 |
| Java producer and consumer tutorials | 3, 7–8 |
| Share Consumer, Admin, Connect, and Streams APIs | 9, 17–22 |
| Configuration and generated config references | 24, Appendix A |
| Design principles, event modeling, and network protocol | 1–2, 10, 34 |
| Implementation: distribution, records, logs, network, replication, offsets | 4–5, 10, 12–16, 38–39 |
| Operations: KRaft, maintenance, data centers, tiered storage, monitoring | 5–6, 14, 21–30 |
| Security and component security | 25–26 |
| Connect order pipeline, source/sink development, REST operations, replication | 20–21, 35–36 |
| Streams order pipeline, keyed joins, windows, state, testing, and upgrades | 17–19, 36–37 |
| Security model, monitoring, configuration, and operations runbooks | 24–30 |
| Plain-language concepts and terminology | 1–2, Appendix B |
| Finance and retail applications | 32–33 |
| Testing, extension, source tracing, and end-to-end record tour | 35–38 |
| Subject coverage and evidence boundaries | [Appendix D](appendix-d-coverage-and-scope.md) |

The main journey is: understand the business need; model records and keys; produce and consume; follow the broker, protocol, log, replication, and coordinator boundaries; build with Streams or Connect; then secure, operate, test, and recover the resulting system.

## Public contract, implementation, and tests

Use the public client API for application behavior. Internal implementation packages explain how Kafka currently realizes that behavior but can change between releases. Generated protocol classes reflect message schemas; they are not a recommendation to construct network requests directly from applications. Test-only modules and fixtures help Kafka's own build and should not be assumed to be published application dependencies.

To trace a claim, start from the API method or configuration definition, follow the implementation path, and find a focused test that exercises the relevant success or failure condition. A class inventory, module list, or documentation heading alone is not evidence that every branch has been reviewed.

## Coverage and limits

This book covers the main Kafka concepts, supported client workflows, architecture boundaries, representative internals, and finance/retail design examples. It does not enumerate every class, API overload, configuration combination, error path, connector, test, or generated protocol field. It does not claim that every line of Kafka source has been read and documented. Kafka continues to evolve; always check a release-specific API contract and configuration definition before deployment.

## Key terms in this chapter

| Term | Meaning | First deep treatment |
| --- | --- | --- |
| Gradle module | A build unit with its own code, dependencies, and tasks. | Chapter 39 |
| Public API | A contract intended for application use and compatibility. | Chapter 38 |
| Implementation package | Internal code that realizes behavior but may change. | Chapter 38 |
| Test fixture | Support code used to exercise behavior in tests. | Chapter 36 |

## Anti-patterns to watch out for

- Treating a module boundary as a compatibility guarantee. Check the public API contract.
- Importing internal broker classes into an application. Use client APIs and extension SPIs.
- Assuming a test fixture is published to downstream builds. Confirm its artifact and support status.
- Claiming complete source coverage from a module or class inventory. Distinguish inventory from semantic review.

## Best practices

- Start from a public API or configuration definition, then trace implementation and tests.
- Keep protocol schema, generated code, runtime behavior, and tests as separate evidence types.
- Use module names to navigate, and package/API visibility to determine supported use.
- Record version and test context with release-sensitive findings.

## Design checklist

- [ ] Is the type used by the application public and supported?
- [ ] Have implementation and a focused test confirmed the behavior?
- [ ] Are build/test-only dependencies clearly separated from runtime dependencies?
- [ ] Are coverage and version limits stated honestly?

## Summary

Kafka's module map reflects its layered system: public clients, protocol, broker services, storage, metadata, coordinators, processing frameworks, tools, and tests. Use it to navigate a behavior, but rely on public contracts and source-plus-test evidence to make claims.

## Where to go next

Return to the [book index](README.md), use the [concept index](appendix-c-concept-index.md), or follow the method in [reading Kafka from source](38-reading-kafka-source.md).
