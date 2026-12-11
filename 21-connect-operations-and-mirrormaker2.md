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

# 21. Connect operations, transformations, and MirrorMaker 2

Connect operators need to answer two different questions: is a connector configured correctly, and are its tasks making durable progress? A `RUNNING` connector can still have failed tasks, stale offsets, or a downstream system that is rejecting records. MirrorMaker 2 adds another boundary: a successful replication task does not mean that consumer offsets, ACLs, and application cutover are automatically correct.

**What you will learn**

- How to inspect and manage Connect connector and task state.
- How SMTs, predicates, error tolerance, and dead-letter queues fit together.
- How MirrorMaker 2 replicates topics and checkpoints consumer offsets.
- What to verify before a cross-cluster payment failover.

## Operate Connect through its REST API

The REST API manages connector configurations, lifecycle, status, task restart, and offsets. In distributed mode, requests may be forwarded to the worker that owns a connector. Treat configuration updates as deployment changes: validate the new configuration, observe task state after the change, and retain a rollback version.

Inspect both connector and task status. A connector may be `RUNNING` while one task is `FAILED`; task restarts should follow diagnosis rather than repeat blindly. Offset inspection and reset support is version-dependent; stop or pause the connector as required by the endpoint contract and confirm the connector's source/sink semantics before changing progress.

The following Java 11+ fragment calls the status endpoint for a named connector. It prints the returned JSON for an operator or monitoring adapter; production code should parse the connector and each task state, apply an authenticated REST client configuration, and avoid logging credentials or full connector configuration.

```java
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

static String readConnectorStatus(HttpClient client, URI statusUri)
        throws IOException, InterruptedException {
    HttpRequest request = HttpRequest.newBuilder(statusUri)
        .timeout(Duration.ofSeconds(5))
        .GET()
        .build();

    HttpResponse<String> response =
        client.send(request, HttpResponse.BodyHandlers.ofString());
    if (response.statusCode() != 200) {
        throw new IOException("Connect status request returned HTTP " + response.statusCode());
    }
    return response.body();
}

// Example target: http://connect-worker:8083/connectors/inventory-source/status
```

The URI and `HttpClient` are supplied by the calling service so that endpoint selection, TLS, authentication, and timeouts remain deployment-owned. An HTTP success response only means the REST request succeeded; the JSON body still needs task-level health evaluation.

## SMTs and failure routing

A single message transform (SMT) is a per-record transformation in a connector pipeline. Kafka Connect applies configured transforms in order. Predicates can conditionally apply a transform; they do not replace validation in the connector or sink. Keep transforms deterministic and lightweight. A transform that masks a retail customer identifier must not accidentally leave the original in a header or key.

`errors.tolerance`, `errors.deadletterqueue.topic.name`, and related error-reporting settings control whether supported record-processing errors fail the task or can be routed to a dead-letter topic. Tolerance does not make an unavailable sink healthy, and a dead-letter record still needs a consumer, retention plan, and redrive policy. Include enough context to identify the original topic, partition, and offset without exposing sensitive data.

```mermaid
flowchart LR
  K[customer-activity] --> C[Connect sink task]
  C --> P{Predicate}
  P -->|match| T[Mask customer identifier]
  P -->|no match| S[Sink conversion and write]
  T --> S
  C -->|record error when tolerated| D[Dead-letter topic]
  D --> R[Reviewed redrive workflow]
```

## MirrorMaker 2 across clusters

MirrorMaker 2 is built from Kafka Connect connectors: `MirrorSourceConnector` copies records, `MirrorCheckpointConnector` emits consumer-offset checkpoints, and `MirrorHeartbeatConnector` provides cross-cluster reachability signals. A replication policy determines remote topic names. Offset translation maps offsets between clusters; it is not a promise that every consumer can move between clusters without application coordination.

For payment disaster recovery, define source and target authority, producer routing, consumer group cutover, duplicate handling, and reconciliation before a region failure. For retail, replicate `order-events` and `inventory-movements` with a clear active/passive or active/active ownership model. Avoid two regions independently writing the same logical key unless conflict resolution is designed.

```mermaid
sequenceDiagram
  participant P as payment-api
  participant A as Primary cluster
  participant M as MirrorMaker 2
  participant B as Recovery cluster
  participant C as ledger-service
  P->>A: Produce payment-events
  A-->>M: Source connector fetches records
  M->>B: Replicate remote topic
  M->>B: Publish checkpoint and heartbeat data
  Note over B,C: Cutover requires an explicit consumer-offset and producer-routing plan
```

Use explicit bootstrap servers, topic filters, replication policy, and security settings for each cluster. MirrorMaker 2 properties are deployment-specific; never copy passwords into a config committed to source control. Monitor replication latency, task failures, checkpoint freshness, and the lag of target-cluster consumers.

## Key terms in this chapter

| Term | Meaning | First deep treatment |
| --- | --- | --- |
| SMT | A single-record transformation applied by a Connect pipeline. | Chapter 21 |
| Dead-letter queue | A topic used to hold records that failed configured processing. | Chapter 21 |
| MirrorMaker 2 | A Connect-based set of connectors for cross-cluster replication. | Chapter 21 |
| Offset translation | Mapping a source-cluster offset to its replicated position. | Chapter 21 |

## Anti-patterns to watch out for

- Restarting every failed task without inspecting its error. Fix the root cause before restarting.
- Using an SMT to implement complex business rules. Put durable business logic in a service or Streams topology.
- Treating a dead-letter queue as data disposal. Define ownership, redrive, retention, and alerts.
- Assuming mirrored topic offsets equal source offsets. Use checkpoint and translation mechanisms.
- Enabling active-active replication without conflict semantics. Establish write ownership or deterministic resolution.

## Best practices

- Version connector configurations and validate them before rollout.
- Alert on failed tasks and on source-offset or sink-commit staleness.
- Minimize sensitive fields before records leave their trust boundary.
- Exercise failover, offset translation, and failback with the actual replication policy.

## Design checklist

- [ ] Are connector, task, and offset states monitored separately?
- [ ] Does every SMT have a bounded, deterministic responsibility?
- [ ] Is the dead-letter redrive path tested and access-controlled?
- [ ] Are cross-cluster ownership and offset cutover rules explicit?

## Summary

Connect operations require task-level diagnosis and explicit handling for conversion, transform, and sink failures. MirrorMaker 2 replicates Kafka data and provides checkpoint mechanisms, but disaster recovery still requires a deliberate application cutover plan.

## Where to go next

Read [Kafka Connect architecture](20-kafka-connect-architecture-and-development.md), [Admin API operations](22-admin-api-and-cluster-operations.md), and [deployment and multi-datacenter design](29-deployment-kubernetes-and-multi-datacenter.md).
