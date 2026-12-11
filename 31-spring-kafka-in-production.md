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

# 31. Spring Kafka in production

Many payment and retail services use the Spring ecosystem around Kafka clients. Spring Kafka provides templates, listener containers, error handlers, and integration with Spring configuration. It does not change Kafka's partition ordering, offset, transaction, or broker durability semantics.

Spring Kafka is a separate project, not part of the Apache Kafka source tree. Its public API and compatibility matrix vary by release. The examples below use API names commonly found in Spring Kafka, but check them against the Spring Kafka and Spring Boot versions actually deployed; this chapter makes no claim that Spring Boot 4 integration is defined by the Kafka repository.

**What you will learn**

- How `KafkaTemplate` and `@KafkaListener` map to native clients.
- How acknowledgment and error handling affect offset progress.
- Why database-plus-Kafka work is still not one atomic transaction.

## Map the wrapper to the client

`KafkaTemplate` sends through a producer factory. A listener container owns the consumer poll loop for an `@KafkaListener` method. Container concurrency is constrained by partition assignment: more listener threads than available partitions do not create parallelism for that topic.

The listener container's acknowledgment mode controls when the framework commits offsets. A method returning successfully is not automatically equivalent to a durable database commit. If the listener writes to an external system, use idempotent writes and choose commit behavior that matches the side-effect boundary.

```mermaid
flowchart LR
  App[Payment service] --> KT[KafkaTemplate]
  KT --> KP[KafkaProducer]
  KP --> T[(payment-events)]
  T --> KC[KafkaConsumer owned by container]
  KC --> L[@KafkaListener]
  L --> DB[Idempotent ledger operation]
  L --> ACK[Container acknowledgment and offset commit]
```

## Payment listener and failure handling

```java
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
final class PaymentEventListener {
    private final LedgerService ledgerService;

    PaymentEventListener(LedgerService ledgerService) {
        this.ledgerService = ledgerService;
    }

    @KafkaListener(topics = "payment-events", groupId = "ledger-service")
    void onPayment(ConsumerRecord<String, String> record) {
        ledgerService.applyOnce(record.key(), record.value());
    }
}
```

The listener's actual ack mode, retry behavior, deserialization handling, and transaction setup live in Spring configuration. `applyOnce` must use a stable event identity and an idempotency boundary; a consumer can see a record again after a crash. Configure a dead-letter path only when it has ownership, retention, alerting, and a replay procedure.

Spring Kafka versions commonly provide `DefaultErrorHandler`, `DeadLetterPublishingRecoverer`, and retry-topic support. These are framework APIs, not Kafka client APIs. Blocking retries can hold partition progress; retry topics can change processing order. Select based on the invariant rather than treating one handler as universally correct.

## Transactions and external effects

Spring Kafka can coordinate a Kafka transaction for output records and consumed offsets, using its Kafka transaction integration. This is the same Kafka-only atomicity boundary discussed in [Chapter 15](15-delivery-guarantees-idempotence-and-transactions.md). Combining a database transaction manager and a Kafka transaction manager does not create one distributed atomic transaction simply by adding `@Transactional`; use an outbox or idempotent destination write.

Spring Boot configuration is typically expressed under `spring.kafka.*`; property names and binding details depend on the Boot version. Map the resulting producer and consumer settings back to the native configuration reference. Do not copy serializer trusted-package settings or secrets into source-controlled files without reviewing their security implications.

```mermaid
sequenceDiagram
  participant C as Listener container
  participant K as Kafka transaction
  participant L as ledger-service database
  C->>K: Begin transaction
  C->>L: Apply payment idempotently
  C->>K: Publish derived Kafka records and offsets
  K-->>C: Commit Kafka transaction
  Note over K,L: Database and Kafka commits are distinct resources
```

## Key terms in this chapter

| Term | Meaning | First deep treatment |
| --- | --- | --- |
| `KafkaTemplate` | Spring Kafka abstraction for sending records. | Chapter 31 |
| Listener container | Spring component that owns the native consumer loop. | Chapter 31 |
| Ack mode | Framework policy for when consumed offsets are committed. | Chapter 31 |
| Dead-letter recoverer | Framework mechanism for publishing failed records to a destination topic. | Chapter 31 |

## Anti-patterns to watch out for

- Treating framework annotations as a different Kafka guarantee. The client and broker semantics still apply.
- Acknowledging before an external side effect is durable. Commit after success or make the effect idempotent.
- Increasing listener concurrency beyond partition capacity without measuring. Extra listeners may remain idle.
- Combining JDBC and Kafka transactions and calling the result atomic. Use an outbox or idempotency.
- Depending on an unverified Spring API version. Check the deployed Spring Kafka documentation and compatibility matrix.

## Best practices

- Configure one listener container policy per distinct processing behavior.
- Make database writes idempotent and preserve event IDs in logs and audit records.
- Choose blocking versus non-blocking retries based on ordering and latency requirements.
- Observe container metrics alongside native producer, consumer, broker, and business-freshness signals.

## Design checklist

- [ ] Is the Spring Kafka version compatible with the Kafka client and Spring Boot release?
- [ ] Does the ack mode align with the external side-effect durability boundary?
- [ ] Are poison records and dead-letter records governed and replayable?
- [ ] Are transactional guarantees described as Kafka-only where appropriate?

## Summary

Spring Kafka simplifies application integration but wraps the same Kafka clients and offset semantics. Understand the container's ack and error behavior, validate framework versions, and keep external side effects idempotent or coordinated through an outbox.

## Where to go next

See [Java producers](07-java-producers.md), [consumers and offsets](08-consumers-groups-offsets-and-rebalances.md), and [delivery guarantees](15-delivery-guarantees-idempotence-and-transactions.md).
