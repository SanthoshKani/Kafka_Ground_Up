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

# 25. Security: TLS, SASL, and ACLs

Kafka security is layered. A secure design protects network traffic, authenticates the connecting identity, authorizes operations on resources, controls resource consumption, and limits sensitive data in payloads and logs. A single setting cannot substitute for the rest.

**What you will learn**

- How TLS, SASL authentication, authorization, quotas, and data governance protect different boundaries.
- How a payment client supplies identity without embedding credentials in code.
- How ACLs enforce least privilege for producers and consumers.

## Security layers

| Layer | Kafka responsibility | Payment/retail example |
| --- | --- | --- |
| Transport encryption | TLS protects data in transit on configured listeners. | Protect payment and customer-event traffic between clients and brokers. |
| Authentication | SASL or TLS client identity establishes a principal. | Identify the payment producer separately from a notification consumer. |
| Authorization | ACLs or configured authorizer policies permit resource operations. | Let fraud scoring read `payment-events` but not alter topic configuration. |
| Quotas | Broker throttling limits configured request/byte usage for entities such as principals or client IDs. | Prevent one inventory importer from saturating traffic for other workloads. |
| Data governance | Application chooses payload fields, retention, and audit controls. | Avoid placing card secrets or unnecessary personal data in event values. |

TLS, SASL, and authorization are distinct. TLS can encrypt a connection without identifying an application principal in the way the authorization policy expects. Successful authentication does not imply permission to read every topic.

```mermaid
flowchart LR
  Client["Payment / retail client"] --> Listener["Broker listener"]
  Listener --> TLS["Transport protection<br/>if configured"]
  TLS --> Auth["Authenticate principal"]
  Auth --> ACL["Authorize resource + operation"]
  ACL --> Quota["Apply entity quota"]
  Quota --> Topic["Topic / group / transaction"]
  Data["Payload minimization + retention policy"] -. governs content and lifecycle .-> Topic
```

Each boundary answers a different question: can the client reach the listener, is the connection protected, who is the caller, is that principal permitted, and how much shared resource may it consume?

## Listeners and protocol

A broker listener binds a network endpoint and associates it with a security protocol such as plaintext, SSL, SASL_PLAINTEXT, or SASL_SSL. The listener name and advertised address must be reachable from the relevant clients. Inter-broker and controller communication have their own network/security design.

For `SASL_SSL`, the TLS connection is established and then SASL authentication occurs over it. SASL mechanisms include different credential and token models; choose one supported by the deployment's identity system. Certificate validation and hostname verification are important to TLS authenticity. Do not disable them to “fix” a certificate error without correcting trust and endpoint configuration.

## Authorization and least privilege

Kafka authorizes actions on resource types such as topics, groups, transactional IDs, cluster operations, and delegation tokens where supported. The principal is derived from the configured authentication path. Effective behavior also depends on authorizer settings and default policy when no ACL matches.

Design permissions per workload:

| Identity | Example access |
| --- | --- |
| `payment-writer` | Write to payment event topics; use only its assigned transactional ID namespace if transactions are needed. |
| `fraud-reader` | Read payment events and use its consumer group; no topic-creation privilege. |
| `inventory-source` | Write inventory changes and use its Connect source identity. |
| `retail-admin` | Controlled topic/config/ACL operations through a separate operator identity. |

Avoid one broad credential shared by producers, consumers, and operators. Use least privilege, rotate credentials, and audit changes. A client ID is useful for metrics and quotas but is not a substitute for an authenticated principal.

## Secrets and configuration

Do not hard-code passwords, tokens, private keys, or truststore passwords in source code, container images, shell history, or examples. Load secret material from an approved secret mechanism; restrict file access; rotate according to operational policy; and redact sensitive fields from logs and diagnostics.

Broker and client security properties must agree on protocol, SASL mechanism, trust chain, principal mapping, and authorization. A typo or an unreachable advertised listener can look like a network failure rather than an authentication failure; observe the relevant stage without logging secrets.

## Quotas and tenant isolation

Kafka quotas can throttle traffic or request usage according to configured entities such as user/principal and client ID. Throttling is a fairness and resource-protection mechanism, not a hard data partition between tenants. Clients must handle throttle responses and retry behavior correctly.

For a shared cluster, separate identities, set quotas based on workload objectives, label clients, and monitor throttled time alongside throughput and latency. Topic naming conventions and ACLs provide logical boundaries but do not by themselves guarantee compute, disk, or network isolation.

## Security design checks

- Are all client, broker, controller, and inter-broker paths protected as required?
- Can clients validate broker identities and certificates?
- Is each application authenticated as its own principal?
- Are topic, group, transactional ID, and cluster permissions limited to required operations?
- Is `client.id` used for operational attribution without treating it as authentication?
- Are quotas configured and monitored for noisy neighbors?
- Are event fields minimized and retention aligned with data sensitivity?
- Are credentials outside the repository and rotated through the platform?

```mermaid
sequenceDiagram
  participant P as payment-api producer
  participant TLS as TLS listener
  participant Auth as SASL authentication
  participant ACL as Authorizer
  participant Topic as payment-events
  P->>TLS: Encrypted connection
  TLS->>Auth: Establish authenticated principal
  Auth->>ACL: Principal requests Write
  ACL->>Topic: Permit only if policy grants access
  Topic-->>P: Produce result
  Note over ACL,Topic: Missing permission is denied, not silently granted
```

### Java: load producer identity from the deployment environment

The application should receive the SASL configuration from its secret-management system rather than committing a password in Java or a properties file. The bootstrap servers, trust configuration, principal, and ACL policy still need to match the deployment.

```java
import java.util.Properties;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.common.config.SaslConfigs;

final class PaymentClientSecurity {
    private PaymentClientSecurity() {}

    static Properties saslProperties() {
        final String jaasConfig = System.getenv("KAFKA_SASL_JAAS_CONFIG");
        if (jaasConfig == null || jaasConfig.isBlank()) {
            throw new IllegalStateException("KAFKA_SASL_JAAS_CONFIG must be supplied by the secret manager");
        }

        final Properties properties = new Properties();
        properties.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_SSL");
        properties.put(SaslConfigs.SASL_MECHANISM, "SCRAM-SHA-512");
        properties.put(SaslConfigs.SASL_JAAS_CONFIG, jaasConfig);
        return properties;
    }
}
```

This configures SASL over TLS but does not create ACLs or configure a private certificate authority. Use the platform's trust configuration and grant the `payment-api` principal only the operations and topics it needs.

## Key terms in this chapter

| Term | Meaning | First deep treatment |
| --- | --- | --- |
| TLS | Transport encryption and peer verification for a connection. | Chapter 25 |
| SASL | Authentication framework used to establish a client principal. | Chapter 25 |
| Principal | Authenticated identity evaluated by authorization policy. | Chapter 25 |
| ACL | Access-control rule granting or denying a principal an operation on a resource. | Chapter 25 |

## Anti-patterns to watch out for

- Treating TLS encryption as authorization. TLS protects the connection; an authorizer still decides whether the principal may write or read.
- Committing JAAS strings or passwords to source control. Load secrets through a managed runtime mechanism and rotate them.
- Granting broad wildcard access by default. Scope permissions to exact topics, groups, and operations.

## Best practices

- Use TLS on client and inter-broker paths where required by the threat model.
- Separate producer, consumer, and administrative identities.
- Test both allowed and denied operations and audit authorization changes.

## Design checklist

- [ ] Is the client identity authenticated on the intended listener?
- [ ] Does the authorizer enforce least privilege for every data-plane operation?
- [ ] Are credentials and trust material delivered and rotated outside the application artifact?
- [ ] Are denial, quota, and certificate-expiry signals monitored?

## Summary

Kafka security is layered: transport encryption, authentication, authorization, quotas, and careful payload governance solve different problems. A secure payment pipeline uses managed credentials and narrow ACLs, then tests both permitted and denied access.

## Where to go next

Next, [observability and performance](30-monitoring-metrics-and-alerting.md) shows how to verify that those controls and the rest of the system are behaving as intended.
