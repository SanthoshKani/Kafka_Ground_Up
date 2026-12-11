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

# 38. Reading Kafka from source

Kafka is not one program with one code path. It is a multi-module Java and Scala system whose behavior also depends on protocol schemas, generated sources, configuration resources, build logic, scripts, tests, and the release/feature state of the cluster. A source-grounded explanation therefore follows ownership across boundaries instead of inferring behavior from a class name or a single code comment.

This chapter gives a repeatable reading method for the two recurring systems in this book: an order event entering Kafka and a payment event being processed by a fraud service. It also explains why a source catalog, a selected semantic review, and a test-coverage report are different evidence.

**What you will learn**

- How to turn a Kafka behavior question into an observable invariant and bounded code path.
- How to distinguish API contracts, implementation, configuration, generated messages, and tests.
- How to state conclusions without over-claiming source coverage or release guarantees.

## First identify the question and its boundary

Begin with an observable question, not a presumed fix:

- Did the producer fail before sending, or did the broker append but the response go missing?
- Is the consumer's current position behind, or is its committed group offset behind?
- Is a topic/leader/replica problem in the metadata control plane or the record data plane?
- Is a Connect source offset safe to advance, or did a sink's external write become durable?
- Is a Streams result wrong because of key placement, event time, state restoration, or serialization?

Each answer leads to a different owner. A producer timeout does not by itself prove a small buffer is the cause. Consumer lag does not by itself prove the partition count is too small. Start by naming the invariant and the evidence that would distinguish the possible causes.

```mermaid
flowchart LR
  Question["Business symptom"] --> Contract["Public API / configuration contract"]
  Contract --> Schema["Protocol schema or event data contract"]
  Schema --> Runtime["Client, broker, coordinator, or framework path"]
  Runtime --> Test["Focused test for the claimed behavior"]
  Runtime --> Outcome["Observed response, state, metric, or durable effect"]
  Test --> Outcome
  Outcome -->|Mismatch| Hypothesis["Revise hypothesis; trace the next owner"]
```

## Follow an order event through its evidence

For a Java producer publishing `OrderPlaced`, use this sequence:

1. **Application contract:** identify the event key, value encoding, headers, timestamp, and duplicate identity.
2. **Public producer contract:** establish what `send`, callback/future completion, `flush`, and close promise.
3. **Protocol definition:** determine the selected Produce API version and the request/response fields that apply.
4. **Client implementation:** trace serialization, partition resolution, accumulation, retry, and response completion.
5. **Broker request path:** trace request dispatch, validation, authorization, quota handling, and per-partition errors.
6. **Partition/storage path:** establish leader state, append behavior, replication wait, and log boundaries.
7. **Tests:** find a test that actually sets up the relevant error or state transition; a similarly named test may not cover it.

The names commonly encountered in this trace—`KafkaProducer`, `RecordAccumulator`, `Sender`, `NetworkClient`, `KafkaApis`, `ReplicaManager`, `Partition`, and `UnifiedLog`—identify cooperating boundaries. No single one is proof of the complete behavior.

For a fraud consumer, continue beyond the user-topic append: the consumer fetches from the partition leader, processes records, and commits the next offset through the group coordinator. The record and committed offset live in different coordinator/data paths. If the consumer transactionally publishes a decision, the transaction coordinator and transaction markers add a further boundary.

## Treat non-class inputs as source too

Important Kafka behavior is not represented by class declarations alone.

| Input kind | What it governs | Example in the book |
| --- | --- | --- |
| Protocol message schemas | API keys, version ranges, field order, nullability, and tagged fields | [Protocol and record format](10-protocol-and-record-format.md) |
| Generated source | Build output derived from message/config definitions; regenerate instead of editing by hand | [Getting started and compatibility](03-quickstart-and-first-java-round-trip.md) |
| Configuration definitions | Accepted properties, defaults, validation, and scope | [Configuration model](24-configuration-model.md) |
| Runtime resources and service descriptors | Plugin registration, logging, worker configuration, and test fixtures | [Connect](20-kafka-connect-architecture-and-development.md), [extensions and testing](35-extending-kafka.md) |
| Build logic | Module dependencies, generated-source wiring, compiler and test task configuration | [Source concordance](39-module-and-package-map.md) |
| Launch and operations scripts | Process startup, command argument handling, environment assumptions | [Getting started](03-quickstart-and-first-java-round-trip.md), [operations](22-admin-api-and-cluster-operations.md) |
| Tests and test harnesses | Executable assertions and setup for particular paths and failure cases | [Extensions and testing](35-extending-kafka.md) |

The declared message schema is the source of truth for a versioned protocol body; generated Java is derived. A sample properties file illustrates a deployment but does not define every default. A unit test proves only the behavior it exercises under its fixture and configuration. An inventory count proves that names were indexed, not that those names were semantically reviewed.

## Configuration: definition is not consumption

To understand a setting such as a topic retention value or producer delivery deadline, answer four separate questions:

1. Which component or resource owns the setting?
2. Where are its type, default, validation, and aliases defined?
3. How is it parsed and combined with inherited or dynamic values?
4. Which runtime code consumes the effective value, and which test observes the effect?

For example, the broker's default segment size and a topic's segment-size override ultimately influence log rolling. They are not producer settings, and a configured threshold is one roll condition among several. Follow the [configuration model](24-configuration-model.md) and [storage chapter](13-log-segments-retention-and-compaction.md) rather than assuming a similarly named key has the same scope everywhere.

## Choose tests that can observe the claim

| Test layer | Useful for | Does not establish by itself |
| --- | --- | --- |
| Unit test | Serialization edge cases, validation, retry decisions, state transitions under a controlled fixture | Multi-broker failure behavior or external-system atomicity |
| Topology test | Deterministic Kafka Streams transformations, timestamps, and state updates | Broker authorization, replication, or distributed restoration |
| Broker/module integration test | Real client requests, coordinator behavior, transactions, and broker-backed semantics | Multi-process deployment behavior not configured by the test |
| Cluster/system test | Controller/broker interaction, replica movement, rebalances, upgrades, and failure scenarios when present | Every production topology or all possible failures |
| Coverage report | Which measured source lines/branches were executed by the selected tests | Semantic understanding, requirement completeness, or untested modules |

Before citing a test, verify its setup and assertions. A test with “transaction” in its name might cover producer initialization but not an external database effect; a consumer unit test may mock the broker and never exercise a coordinator.

## Keep these evidence claims separate

| Evidence type | What it can support | What it cannot support alone |
| --- | --- | --- |
| Source-location catalog | Where named declarations appear | Lifecycle, collaborators, correctness, or test completeness |
| Selected semantic note | An explanation of reviewed code paths and boundaries | Repository-wide semantic coverage |
| Generated configuration reference | Enumerated public settings or API surfaces for a release | Every setting's runtime effect or every error branch |
| Focused test result | A tested behavior passed in a stated scope | That all behaviors or branches passed |
| Coverage percentage | Measured line/branch execution for one configured scope | 100% correctness or 100% understanding |

The [concordance and coverage chapter](39-module-and-package-map.md) records the source-knowledge inventory's own limits. It distinguishes a declaration catalog from selected semantic notes and measured tests, and does not claim that every source file, class, overload, configuration path, protocol version, or failure state has been read and explained.

## Practical review checklist

- State the Kafka release/build context and feature level relevant to the claim.
- Start from the public API or configuration contract, then trace implementation ownership.
- Trace request schema/version when a network behavior is involved.
- Separate control-plane metadata, user-topic data, coordinator state, and external state.
- Inspect focused tests and check what they actually assert.
- Distinguish an observed fact from a hypothesis or an inferred consequence.
- Keep examples consistent with their declared key, serializer, partition, and offset assumptions.
- Avoid claiming global order, external exactly-once effects, physical-media flush, or complete source coverage without evidence.

```mermaid
flowchart LR
  Q["Observable question"] --> API["Public API / config definition"]
  API --> Impl["Owning implementation path"]
  Impl --> State["State, protocol, and failure boundary"]
  State --> Test["Focused test that observes the invariant"]
  Test --> Claim["Version-bounded explanation"]
  Claim -->|new evidence| API
```

## Key terms in this chapter

| Term | Meaning | First deep treatment |
| --- | --- | --- |
| Contract | Publicly observable behavior an API or configuration promises. | Chapter 38 |
| Implementation | Internal code that realizes behavior in a particular release. | Chapter 38 |
| Focused test | Test capable of observing the state or outcome named by a claim. | Chapter 36 |
| Evidence boundary | The exact behavior and conditions supported by the inspected code and test. | Chapter 38 |

## Anti-patterns to watch out for

- Inferring behavior from a class name or comment alone. Trace the call path and inspect tests for the claimed condition.
- Treating generated code as the source of the business contract. Read the schema and the consumer/producer behavior that uses it.
- Generalizing one test result to all protocol versions, failure states, or configurations. State the tested boundary and release.

## Best practices

- Start with one observable question and list competing explanations before inspecting code.
- Follow configuration from declaration through validation to every consuming path.
- Keep API, implementation, protocol, persistence, and test evidence distinct.

## Design checklist

- [ ] Is the claim bounded by a Kafka release and configuration?
- [ ] Have both the implementation path and a relevant test been inspected?
- [ ] Are failure behavior and state ownership identified?
- [ ] Does the explanation avoid treating a partial inventory as exhaustive review?

## Summary

A source-grounded explanation follows a specific behavior from contract through implementation and state to a test that can observe the invariant. The conclusion should be no broader than the evidence.

## Where to go next

This method makes the book auditable and maintainable: when Kafka changes, revisit the contract, implementation, and test for the affected behavior rather than treating an old class map or generated artifact as timeless truth. Continue with the [module and package map](39-module-and-package-map.md).
