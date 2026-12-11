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

# 26. Quotas and multi-tenancy

A batch analytics consumer can use enough broker capacity to delay `payment-events` reads during a trading peak. A retail flash sale can create the opposite pressure: storefront traffic competes with background recommendation builds. Quotas let administrators limit selected client or principal usage and provide throttling, but they do not create a hard boundary around storage, partitions, metadata, or every shared resource.

**What you will learn**

- Which identities and quota types Kafka uses.
- How the broker throttles requests and how clients observe it.
- How quotas fit alongside ACLs, topic ownership, and cluster sizing.

## Tenant identity and quota dimensions

Kafka client quotas can be applied to user principals, client IDs, or combinations of these entity types; the entity model also supports IP-based limits for applicable quota types. The authenticated principal is the security identity. A client ID is useful for service attribution but is not a substitute for authentication.

Common quota keys include `producer_byte_rate`, `consumer_byte_rate`, and `request_percentage`; connection creation quotas are also available. Quota type and entity support depend on the exact broker release. The broker measures usage over quota windows and can delay requests when a client exceeds its effective limit. The response includes throttle time, and Kafka clients honor broker throttling.

Quotas help fairness and protect critical traffic. They do not guarantee that the payment consumer will meet a latency target if the group is under-provisioned, partitions are skewed, or the database is unavailable.

```mermaid
flowchart LR
  U[Authenticated principal] --> ACL[ACLs: may this action occur?]
  U --> Q[Quota: how much client traffic is allowed?]
  T[Topic and partitions] --> S[Shared storage and metadata]
  Q --> B[Broker throttles when quota is exceeded]
  B --> C[Client observes throttle and backs off]
```

## Set a user quota with Admin

This example applies a producer byte-rate limit to the finance principal used by `payment-api`. The value is illustrative; select a limit from measured capacity and service objectives. The API updates quota configuration, not a billing ledger or per-topic storage cap.

```java
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.common.quota.ClientQuotaAlteration;
import org.apache.kafka.common.quota.ClientQuotaEntity;

public final class PaymentQuotaPolicy {
    public static void main(String[] args) throws Exception {
        Properties properties = new Properties();
        properties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        ClientQuotaEntity user = new ClientQuotaEntity(
            Map.of(ClientQuotaEntity.USER, "payment-api"));
        ClientQuotaAlteration change = new ClientQuotaAlteration(user, List.of(
            new ClientQuotaAlteration.Op("producer_byte_rate", 10_000_000.0)));

        try (Admin admin = Admin.create(properties)) {
            admin.alterClientQuotas(List.of(change)).all().get();
        }
    }
}
```

The client may experience request throttling after exceeding its effective quota; callers should not add tight retry loops around throttled requests. Apply the same approach to protect a retail `inventory-service` principal from noisy recommendation rebuilds, while keeping capacity planning and ACL policy separate.

## Isolation is layered

Use topic naming and ACLs for access control, quotas for selected traffic dimensions, and separate clusters where tenants require stronger failure, regulatory, or operational isolation. A shared cluster still shares controller metadata, disk, network, CPU, and broker failure domains. Topic prefixes alone do not authenticate a tenant.

For onboarding, create topics with approved retention and replication, create least-privilege ACLs, set principal/client quotas, and test with the tenant's real identity. For offboarding, stop clients, revoke credentials and ACLs, decide what data must be retained, and verify asynchronous topic or remote-data cleanup before claiming deletion.

```mermaid
sequenceDiagram
  participant P as payment-api
  participant B as Broker
  participant F as fraud-scorer
  P->>B: Produce payment-events
  B->>B: Check principal/client quota
  alt Within quota
    B-->>P: Append result
  else Over quota
    B-->>P: Throttle response
    P->>P: Respect throttle and observe send latency
  end
  F->>B: Fetch fraud-signals under separate client identity
```

## Key terms in this chapter

| Term | Meaning | First deep treatment |
| --- | --- | --- |
| Quota | A configured limit on selected client usage dimensions. | Chapter 26 |
| Principal | The authenticated Kafka identity used in authorization decisions. | Chapter 25 |
| Client ID | A client-provided label used for metrics and quota matching. | Chapter 26 |
| Throttle time | Broker-requested delay communicated to a throttled client. | Chapter 26 |

## Anti-patterns to watch out for

- Treating quota as a tenant security boundary. Enforce access with authentication and ACLs.
- Setting one limit without measuring peaks and per-broker distribution. Test the service objective under load.
- Using a client ID as trusted identity. Bind policy to authenticated principals where isolation matters.
- Assuming quotas cap disk or partition creation. Set separate resource governance and provisioning controls.

## Best practices

- Attribute critical workloads to dedicated authenticated principals and stable client IDs.
- Measure throttling alongside latency, errors, and business freshness.
- Apply quotas through audited, repeatable Admin workflows.
- Use separate clusters when shared resource and failure domains are unacceptable.

## Design checklist

- [ ] Are principals authenticated and ACLs least-privilege?
- [ ] Are quota values based on measured traffic and service objectives?
- [ ] Are client IDs stable and used only as supporting identity?
- [ ] Is the required tenant isolation stronger than quotas alone?

## Summary

Quotas are a broker-enforced fairness mechanism for selected usage dimensions. They are useful alongside authentication, ACLs, capacity planning, and careful tenant design, but they do not isolate all cluster resources.

## Where to go next

Continue with [security: TLS, SASL, and ACLs](25-security-tls-sasl-acls.md) and [monitoring metrics and alerting](30-monitoring-metrics-and-alerting.md).
