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

# 35. Extending Kafka

Most Kafka applications should use public client and framework APIs. Extend Kafka only when a supported hook expresses the needed behavior; internal broker/client classes are not general-purpose plugin APIs and can change between releases.

```mermaid
flowchart TD
  Unit["Unit tests<br/>schemas, keys, business rules"] --> Topology["Topology tests<br/>Streams transformations"]
  Topology --> BrokerTest["Broker integration<br/>producer, consumer, groups, transactions"]
  BrokerTest --> System["System / failure tests<br/>replicas, rebalances, upgrades"]
  Unit -. does not prove .-> Broker["Broker failure behavior"]
  Topology -. does not prove .-> External["External-system atomicity"]
  System --> Evidence["Verify business invariant + Kafka state"]
```

Choose a test layer that can exercise the claim. A topology unit test cannot prove a broker's replication behavior, and a passing broker test cannot prove that an external payment or database effect is atomic.

**What you will learn**

- Which client, Connect, Streams, and broker extension points are intended for customization.
- How to choose an extension only when the existing public API and configuration do not meet the need.
- How to validate behavior at unit, topology, broker-integration, and failure-test layers.

## Extension points by use case

| Extension | Appropriate role | Example |
| --- | --- | --- |
| Serializer / deserializer / Serde | Convert an application type to/from bytes | Encode a versioned payment event. |
| Producer partitioner | Choose a partition when the record has no explicit partition | Route retail events by a domain-specific key policy. |
| Producer/consumer interceptor | Observe or adjust individual client records at API boundaries | Add trace metadata or collect client-side telemetry. |
| Kafka Connect connector/task | Move data between Kafka and an external system | Read inventory changes or write order events to a search index. |
| Kafka Streams Processor API | Add custom stateful record-processing logic inside a topology | Implement a domain-specific fraud feature processor. |
| Authorizer | Implement resource-operation authorization policy | Enforce a custom identity-to-resource policy. |
| Consumer group partition assignor | Provide server-side assignment for consumer-protocol groups | Use a custom placement policy when the built-in assignors do not meet a requirement. |
| Create-topic policy | Validate each topic-creation request against controller policy | Require an approved prefix or minimum replica count for retail topics. |
| Principal builder | Map an authenticated SASL/TLS context to the Kafka principal used by authorization | Normalize finance-service identities before ACL evaluation. |
| Metrics reporter | Export Kafka client/broker metrics to another monitoring system | Integrate application telemetry. |
| Remote storage manager | Integrate supported tiered log storage behavior | Store older log segments remotely. |

Every extension has lifecycle, configuration, concurrency, error, and resource-release contracts. Read the API/Javadoc for the actual hook before implementing it. A producer interceptor is not a reliable mandatory validation gate if the client treats interceptor failures as non-fatal; validate required business invariants in application logic.

For the KIP-848 consumer protocol, `ConsumerGroupPartitionAssignor` is the server-side extension used by the GroupCoordinator. Register implementations with `group.consumer.assignors`; a client can optionally select a registered name with `group.remote.assignor`. This differs from the client-side `ConsumerPartitionAssignor` used by the classic protocol; the two interfaces are not interchangeable.

## Topic policy and identity extensions

`CreateTopicPolicy` validates create-topic request metadata, such as a topic name, requested partition/replica count, explicit replica assignments, and topic configs. A rejected request receives a policy-violation error for that topic; other topics in the same request can still be processed. The policy does not replace authentication or ACL authorization, and it does not retroactively validate existing topics.

```java
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.apache.kafka.common.errors.PolicyViolationException;
import org.apache.kafka.server.policy.CreateTopicPolicy;

public final class RetailTopicPolicy implements CreateTopicPolicy {
    @Override
    public void configure(Map<String, ?> serverConfigs) {
        Objects.requireNonNull(serverConfigs, "serverConfigs");
    }

    @Override
    public void validate(RequestMetadata request) throws PolicyViolationException {
        if (!request.topic().startsWith("retail.")) {
            throw new PolicyViolationException("Retail topics must use the retail. prefix");
        }

        Short requestedFactor = request.replicationFactor();
        Map<Integer, List<Integer>> assignments = request.replicasAssignments();
        boolean hasThreeReplicas = requestedFactor != null
            ? requestedFactor >= 3
            : assignments != null && !assignments.isEmpty()
                && assignments.values().stream().allMatch(replicas ->
                    replicas != null && replicas.stream().filter(Objects::nonNull).distinct().count() >= 3);
        if (!hasThreeReplicas) {
            throw new PolicyViolationException("Retail topics require at least three replicas");
        }
    }

    @Override
    public void close() {
        // Release resources owned by the policy, if any.
    }
}
```

This policy is an illustrative guardrail, not a complete production placement rule: it does not check broker capacity, rack diversity, inherited broker defaults, or authorization. Configure it with `create.topic.policy.class.name`. In this source version, Kafka documents that the policy runs on the controller; the implementation must have a public no-argument constructor, and its configuration and close lifecycle are controller-owned.

`KafkaPrincipalBuilder` receives an authentication context and produces the principal that downstream authorization evaluates. It changes identity representation; it does not authenticate a caller or grant access. A custom builder must preserve stable identity semantics across broker nodes and must not map unknown identities to a privileged principal.

`MetricsReporter` observes metric initialization, changes, removal, and metric-context changes. Reporters should keep callback work bounded and avoid synchronous network or disk work on metric update paths; buffer/export asynchronously with a bounded queue and an explicit drop/backpressure policy.

## Example: remote log storage provider boundary

Kafka's `RemoteStorageManager` SPI copies a rolled log segment and its auxiliary indexes, fetches segment/index bytes, deletes remote data, and has a configurable lifecycle. A provider for old `compliance-audit` history must make copy and delete idempotent: a retry can repeat either operation. Translate transient provider failures to the SPI's retriable error type and permanent failures to its non-retriable storage error type.

```java
import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.util.Map;
import java.util.Optional;
import org.apache.kafka.server.log.remote.storage.LogSegmentData;
import org.apache.kafka.server.log.remote.storage.RemoteLogSegmentMetadata;
import org.apache.kafka.server.log.remote.storage.RemoteStorageException;
import org.apache.kafka.server.log.remote.storage.RemoteStorageManager;
import org.apache.kafka.server.log.remote.storage.RemoteStorageManager.IndexType;
import org.apache.kafka.server.log.remote.storage.RemoteLogSegmentMetadata.CustomMetadata;

public final class AuditRemoteStorageManager implements RemoteStorageManager {
    private RemoteObjectClient client;

    @Override
    public void configure(Map<String, ?> configs) {
        // Build an application-owned client from non-secret options and a secret provider.
        client = RemoteObjectClientFactory.create(configs);
    }

    @Override
    public Optional<CustomMetadata> copyLogSegmentData(
            RemoteLogSegmentMetadata metadata, LogSegmentData segmentData)
            throws RemoteStorageException {
        // Copy both the log bytes and the indexes under the segment identity.
        client.copySegmentAndIndexes(metadata, segmentData);
        return Optional.empty();
    }

    @Override
    public InputStream fetchLogSegment(
            RemoteLogSegmentMetadata metadata, int startPosition)
            throws RemoteStorageException {
        // The broker consumes and closes this stream; ownership transfers to the caller.
        return client.openSegment(metadata, startPosition, null);
    }

    @Override
    public InputStream fetchLogSegment(
            RemoteLogSegmentMetadata metadata, int startPosition, int endPosition)
            throws RemoteStorageException {
        return client.openSegment(metadata, startPosition, endPosition);
    }

    @Override
    public InputStream fetchIndex(
            RemoteLogSegmentMetadata metadata, IndexType indexType)
            throws RemoteStorageException {
        return client.openIndex(metadata, indexType);
    }

    @Override
    public void deleteLogSegmentData(RemoteLogSegmentMetadata metadata)
            throws RemoteStorageException {
        // Missing remote objects count as already deleted, not as a failed retry.
        client.deleteSegmentAndIndexesIfPresent(metadata);
    }

    @Override
    public void close() throws IOException {
        RemoteObjectClient current = client;
        client = null;
        if (current != null) {
            current.close();
        }
    }

    interface RemoteObjectClient extends Closeable {
        void copySegmentAndIndexes(
            RemoteLogSegmentMetadata metadata, LogSegmentData data) throws RemoteStorageException;
        InputStream openSegment(
            RemoteLogSegmentMetadata metadata, int start, Integer end) throws RemoteStorageException;
        InputStream openIndex(
            RemoteLogSegmentMetadata metadata, IndexType type) throws RemoteStorageException;
        void deleteSegmentAndIndexesIfPresent(
            RemoteLogSegmentMetadata metadata) throws RemoteStorageException;
    }
}
```

`RemoteObjectClientFactory` and the storage adapter methods are application-owned placeholders; this excerpt demonstrates the Kafka SPI boundary, not an object-store implementation. A real provider must also validate its configuration, bound retries/timeouts, meter copy/fetch/delete failures, and test metadata/data consistency. Do not close a stream returned by `fetchLogSegment` or `fetchIndex` inside the provider; the broker owns those returned streams.

## Extension design rules

- Prefer application-level composition over modifying Kafka internals.
- Keep plugin configuration validated, typed, and free of embedded secrets.
- Make `start`/`configure` and `close` behavior explicit, including partial startup failure.
- Respect thread-safety requirements; callbacks and worker tasks may run concurrently or be stopped from another thread.
- Preserve key, schema, header, and offset semantics across transformations.
- Surface failures using the extension contract's error types; do not turn a failed write into success.
- Bound queues, buffers, retries, and external calls.
- Test compatibility and classloading with the exact Kafka/plugin release combination.

## Test at the correct layer

### Unit tests

Test pure business logic, serialization compatibility, event validation, partition-key construction, and transformation behavior without a broker. Include malformed data, nulls/tombstones, duplicate event IDs, and old schema versions where relevant.

### Topology tests

Kafka Streams' topology test utilities are appropriate for deterministic transformation and aggregation behavior. They do not prove broker replication, transactions, rebalances, state restoration, or authorization.

### Broker integration tests

Run real client code against a local or ephemeral Kafka cluster for serialization, send/fetch, group assignment, commits, transactions, and Admin operations. Use a multi-broker setup to test replication and broker failure; a single broker cannot validate ISR or leader failover behavior.

### System/failure tests

Validate behavior across process/network failures, consumer rebalances, controller changes, rolling upgrades, storage recovery, and external-system outages when those are part of the service objective. A test passing in one process does not establish a production failure guarantee.

## Essential correctness cases

For a payment pipeline:

- Producer retry after ambiguous response.
- Consumer crash before and after the ledger effect.
- Duplicate business event ID.
- Transaction abort and `read_committed` visibility.
- Rebalance during processing and failed offset commit.
- Deserialization failure and explicit quarantine/replay decision.

For a retail pipeline:

- Hot SKU and partition skew.
- Inventory update replay into an idempotent projection.
- Tombstone handling in a compacted current-state topic.
- Streams task migration and changelog restoration.
- Connect sink failure after external write but before offset commit.
- Key/partition mapping change after a partition increase.

## Anti-patterns to watch out for

- A new producer or consumer for every event/request instead of lifecycle reuse.
- Blocking producer callbacks or doing external I/O on them.
- Sharing a `KafkaConsumer` across threads.
- Committing offsets before the matching work is durable.
- Committing past unfinished records in a partition.
- Blind retries after uncertain external effects.
- Assuming Kafka's exactly-once mode includes SQL, HTTP, email, or payment-provider effects.
- Increasing partitions, buffers, timeouts, or retries without measuring the bottleneck.
- Using compaction as a substitute for complete audit history.
- Treating a DLQ as data recovery unless records preserve context and a replay process exists.
- Writing a custom plugin against private implementation details.
- Logging credentials, payment data, or sensitive customer payloads.

## How to investigate an unexpected result

1. State the observable symptom and the expected business invariant.
2. Identify which boundary owns it: serializer, producer, protocol, broker handler, partition, storage, coordinator, framework, or destination.
3. Inspect the public API contract, then trace the implementation and focused tests for the deployed version.
4. Reproduce the smallest failure mode and capture per-partition/client/coordinator signals.
5. Change one cause at a time; verify correctness and performance under retry/failure.

```mermaid
flowchart TD
  Need["Payment or retail requirement"] --> BuiltIn{"Can public API/configuration express it?"}
  BuiltIn -->|yes| Configure["Use built-in behavior"]
  BuiltIn -->|no| SPI["Select documented extension SPI"]
  SPI --> Scope["Define lifecycle, ownership, and failure semantics"]
  Scope --> Unit["Unit test"]
  Unit --> Integration["Integration test with Kafka"]
  Integration --> Failure["Failure and upgrade test"]
  Failure --> Release["Version and package extension"]
```

### Java: observe payment sends with a producer interceptor

An interceptor is a client-side hook, not a broker plugin. This minimal example observes send failures without changing the record or blocking the producer's sender thread. Register the interceptor through the producer configuration and use an approved metrics/logging system in a deployed service.

```java
import java.util.Map;
import org.apache.kafka.clients.producer.ProducerInterceptor;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;

public final class PaymentSendObserver
        implements ProducerInterceptor<String, String> {
    private static final System.Logger LOGGER =
        System.getLogger(PaymentSendObserver.class.getName());

    @Override
    public ProducerRecord<String, String> onSend(ProducerRecord<String, String> record) {
        return record;
    }

    @Override
    public void onAcknowledgement(RecordMetadata metadata, Exception exception) {
        if (exception != null) {
            LOGGER.log(System.Logger.Level.ERROR, "Kafka send failed", exception);
        }
    }

    @Override
    public void configure(Map<String, ?> configs) {}

    @Override
    public void close() {}
}
```

The interceptor must not block, mutate business meaning, or replace the producer callback as the application's delivery contract. It may observe client send outcomes; the payment service still decides retry, outbox, and business idempotency policy.

## Key terms in this chapter

| Term | Meaning | First deep treatment |
| --- | --- | --- |
| Extension point | Public interface intended for application or plugin customization. | Chapter 35 |
| SPI | Service-provider interface used to load a supported implementation. | Chapter 35 |
| Interceptor | Client hook that observes or transforms records around send or receive. | Chapter 35 |
| Lifecycle | Configure, start/use, and close sequence an extension must honor. | Chapter 35 |

## Best practices

- Prefer built-in features and public extension interfaces over internal implementation classes.
- Keep extension state bounded, thread-safe, and closed with its owner.
- Test plugin discovery, configuration, shutdown, failure, and compatibility on the target Kafka release.

## Design checklist

- [ ] Is the chosen interface documented as a supported extension point?
- [ ] Are thread-safety, ownership, error behavior, and cleanup clear?
- [ ] Does the extension preserve key, ordering, and delivery semantics?
- [ ] Are behavior and packaging tested across supported versions?

## Summary

Kafka has extension points across clients, Connect, Streams, and broker services, but internal classes are not general plugin APIs. Select the narrowest supported SPI and validate lifecycle, failure, packaging, and version compatibility.

## Where to go next

Use the [glossary](appendix-b-glossary.md) for terminology and the [module and package map](39-module-and-package-map.md) for the documentation map and source-review limits. The [book index](README.md) returns to the reading path.
