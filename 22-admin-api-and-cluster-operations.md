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

# 22. Admin API and cluster operations

The Java `Admin` interface is a client for Kafka cluster and metadata operations. It creates and describes topics, reads and alters configuration, inspects groups and offsets, manages ACLs and credentials, and supports selected partition/cluster maintenance operations. It does not produce or consume application records; use producer and consumer APIs for the data plane.

**What you will learn**

- How Java `Admin` performs cluster metadata and resource operations.
- Why each Admin call and each resource result must be handled asynchronously.
- How to make topic provisioning and maintenance observable and repeatable.

```mermaid
sequenceDiagram
  participant Operator as Finance / retail operator
  participant Admin as Java Admin client
  participant Cluster as Controller or broker
  participant Resource as Topic, group, ACL, or partition
  Operator->>Admin: Describe current state
  Admin->>Cluster: Versioned Admin request
  Cluster-->>Admin: Per-resource result
  Admin-->>Operator: Typed result / KafkaFuture
  Operator->>Admin: Apply bounded change
  Admin->>Cluster: Alter or maintenance request
  Cluster->>Resource: Validate and update state
  Cluster-->>Admin: Operation outcome
  Operator->>Admin: Re-describe and verify
```

Admin calls are control-plane operations. A successful future or caller timeout is not a substitute for re-reading actual state and checking application impact.

## An asynchronous control-plane client

Admin operations commonly return typed result objects with `KafkaFuture` values. A batch request is not generally atomic across every named resource. Some operations also complete before all brokers have observed the resulting metadata. A caller timeout means “the caller stopped waiting,” not necessarily “Kafka did not apply the change.” Re-describe state before retrying an operation with uncertain outcome.

```java
Properties properties = new Properties();
properties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, "broker-a:9092,broker-b:9092");
properties.put(AdminClientConfig.CLIENT_ID_CONFIG, "retail-platform-ops");
properties.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "60000");

try (Admin admin = Admin.create(properties)) {
    String clusterId = admin.describeCluster().clusterId().get(30, TimeUnit.SECONDS);
    System.out.println("Connected to cluster " + clusterId);
}
```

The `Admin` interface is thread-safe. Reuse an instance for the owning application's lifecycle and close it once. Use bounded waits, inspect per-resource futures, and avoid logging credentials or sensitive configuration. Add the cluster's authentication settings from a secret-management mechanism.

## Provision an order topic

```java
NewTopic orders = new NewTopic("order-events", 12, (short) 3)
    .configs(Map.of(
        TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, "2",
        TopicConfig.RETENTION_MS_CONFIG, "604800000"));

CreateTopicsResult created = admin.createTopics(Collections.singleton(orders));
created.values().get("order-events").get(60, TimeUnit.SECONDS);

TopicDescription description = admin.describeTopics(Collections.singleton("order-events"))
    .topicNameValues().get("order-events").get(30, TimeUnit.SECONDS);
System.out.println(description.partitions());
```

The numbers are illustrative only. Select partition count from throughput, key distribution, consumer parallelism, broker capacity, and operational limits. Select replication and minimum ISR from failure requirements. A one-broker learning cluster cannot demonstrate multi-broker redundancy.

Increasing partition count is supported; decreasing it is not. New partitions do not redistribute old records, and keyed producers may map a key differently after the increase. Treat a partition-count change as a data-placement and ordering decision, not a harmless capacity toggle.

## Common Admin operation families

| Need | Admin operation family | Caution |
| --- | --- | --- |
| Create, list, describe, delete topics | Topic operations | Deletion removes data and metadata asynchronously; verify target and lifecycle. |
| Increase partition count | Partition creation/increase | Cannot reduce; may change key mapping. |
| Read/alter topic or broker configuration | Config operations | Inspect effective config and resource source; per-resource update boundaries apply. |
| Inspect consumer groups | Group describe/list operations | Group state, assignment, and offsets are different views. |
| Read or reset offsets | Group/offset operations | Resetting progress changes replay behavior; plan destination idempotency. |
| Inspect partition offsets | List offsets | Beginning/end are log bounds, not committed group offsets. |
| Manage ACLs and credentials | Security operations | Confirm principal, resource, and least privilege. |
| Reassign replicas/elect leaders | Partition maintenance | Can affect availability, throughput, and data safety. |

Use incremental configuration changes for individual keys where supported, rather than replacing an entire resource configuration without understanding inherited defaults. Verify every mutation by describing the resource afterward.

## A safe operational rhythm

For any mutation:

1. Define the expected end state and affected topic/group/partition identifiers.
2. Read current state and confirm the target is correct.
3. Check authorization, maintenance window, replication/ISR health, and downstream impacts.
4. Apply a bounded, observable operation; inspect every per-resource result.
5. Re-describe and compare actual state to the plan.
6. Watch the relevant broker, partition, client, and downstream metrics.
7. Record a rollback or compensating procedure before destructive operations.

Topic deletion, offset reset, `deleteRecords`, unclean leader election, partition reassignment, transaction termination, and quorum membership changes are not routine application startup tasks. Use explicit review and recovery steps.

## Operations for finance and retail

- For finance, use Admin to verify payment topics, replication/configuration, ACL scope, and consumer group progress. Do not let an application silently create production topics with accidental defaults.
- For retail, inspect inventory projection lag, partition leadership, and source/sink connector status before changing partition or retention settings.
- For either domain, distinguish metadata propagation delay from a failed mutation. Verify the resulting state rather than retrying blindly.

```mermaid
flowchart TD
  Request["Operator request: create or alter"] --> Validate["Validate names, limits, and authorization"]
  Validate --> Admin["Admin client sends request"]
  Admin --> Broker["Controller or broker applies operation"]
  Broker --> Result["Per-resource future completes"]
  Result --> Describe["Describe resulting state"]
  Describe --> Check{"Matches intended state?"}
  Check -->|yes| Done["Record outcome"]
  Check -->|no| Diagnose["Diagnose before retrying"]
```

## Key terms in this chapter

| Term | Meaning | First deep treatment |
| --- | --- | --- |
| Admin | Java client interface for cluster and resource operations. | Chapter 22 |
| `KafkaFuture` | Asynchronous result associated with an Admin operation. | Chapter 22 |
| Topic description | Cluster view of partitions, replicas, and configuration. | Chapter 22 |
| Alteration | Requested change to a cluster resource or configuration. | Chapter 22 |

## Anti-patterns to watch out for

- Retrying a timed-out create/alter blindly. First describe the resource because the server may have applied the request before the response was lost.
- Treating a completed future as proof of business correctness. Verify the resulting resource state and application-level invariant.
- Increasing partitions without considering key remapping and ordering. Treat partition count as a deliberate data-model decision.

## Best practices

- Use bounded timeouts, close Admin clients, and inspect each resource result.
- Make provisioning idempotent by describing current state before applying changes.
- Keep least privilege and separate operational credentials from application credentials.

## Design checklist

- [ ] Is the operation supported by the target Kafka release and authorized for the principal?
- [ ] Is partial success handled per resource?
- [ ] Is post-operation state described and checked?
- [ ] Is there a rollback or compensating action for destructive changes?

## Summary

The Admin client exposes asynchronous operations for cluster resources, but network timeouts can leave outcomes ambiguous and a successful API result cannot validate a business decision. Safe automation describes, changes, and verifies state.

## Where to go next

The Admin client can inspect cluster metadata and operation outcomes; it cannot determine whether a business action was semantically correct. Continue with [security and multi-tenancy](25-security-tls-sasl-acls.md).
