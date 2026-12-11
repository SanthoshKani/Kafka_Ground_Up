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

# 32. Financial systems by design

Financial pipelines make Kafka's boundaries visible. A payment must not be silently lost, fraud decisions must arrive within an objective, trading feeds may require per-instrument order, and audit/reconciliation must explain what happened after retries and failures. Kafka can move and retain events; the business system must define authoritative state, idempotency, privacy, and recovery.

**What you will learn**

- How to separate payment commands from authoritative payment outcome events.
- How to design fraud, ledger, trading, and audit streams around key and ordering invariants.
- How to keep Kafka transactions distinct from external financial-system effects.

## Separate command acceptance from payment outcomes

A useful payment event flow is:

```mermaid
flowchart LR
  API["Payment command API"] --> PAY["Payment orchestrator"]
  PAY -->|PaymentCreated| EVT[("payment-events")]
  EVT --> PROC["Payment processor"]
  PROC -->|Authorized / Declined| EVT
  EVT --> FRAUD["Fraud decision"]
  EVT --> LEDGER["Ledger projection"]
  EVT --> AUDIT["Reconciliation and audit"]
  EVT --> NOTIFY["Customer notifications"]
```

Define whether the API response means “command accepted,” “payment authorization completed,” or “settlement completed.” These are distinct business outcomes. A Kafka producer acknowledgement only describes a Kafka write under the selected policy; it is not confirmation from a card network or settlement system.

Use stable business IDs such as `paymentId` and unique event IDs. Store monetary values as integer minor units with an explicit ISO currency or use a well-defined decimal representation. Never use binary floating-point for money. Include the event schema/version and the event-time meaning; do not assume Kafka timestamps express settlement time.

### Payment topics are contracts, not merely queues

Give each stream one meaning and an owner. A command asks another component to act; an event states a fact that has already occurred. Model a decline as a fact, not as a failed Kafka send. The following topic plan is illustrative:

| Topic | Key | Example record | Ordering/recovery purpose |
| --- | --- | --- | --- |
| `payment-events` | `paymentId` | `PaymentCreated`, `PaymentAuthorized`, `PaymentDeclined`, `PaymentCaptured`, `PaymentReversed` | Lifecycle facts can be replayed and independently consumed by fraud, ledger, and reconciliation groups. |
| `fraud-signals` | `accountId` | Risk signal with stable `decisionId` | Keep one account's risk history together; a decision ID supports idempotent downstream effects. |
| `ledger-postings` | `ledgerAccountId` | Balanced debit/credit posting | Serialize postings for one ledger account; transfers across accounts still need an explicit multi-account model. |
| `trade-orders` | `orderId` | Client trade instruction | Preserve the lifecycle of one client order. |
| `trade-executions` | `instrumentId` | Fill or execution | Preserve partition-local order for executions of one instrument. |
| `market-prices` | `instrumentId` | Latest quote, compacted by instrument | Restore the latest quote without treating it as a complete price history. |
| `compliance-audit` | `entityId` | Immutable, long-retained audit fact | Keep the audit trail separate from mutable current-state views. |

Example event envelope (the payload is a contract owned by the application, not a Kafka wire schema):

```json
{
  "eventId": "evt-73a1",
  "schemaVersion": 1,
  "eventType": "PaymentAuthorized",
  "paymentId": "pay-2048",
  "accountId": "acct-991",
  "amountMinor": 12500,
  "currency": "USD",
  "occurredAt": "2026-12-11T14:30:00Z"
}
```

Keep the stable `eventId` across retries of the same business fact. Keep `paymentId` as the partition key when payment-lifecycle ordering is the requirement; put `eventId` in the envelope or a header for deduplication and trace correlation. Neither key nor event ID is a substitute for provider idempotency or a database uniqueness constraint.

When a relational database is authoritative, a transactional outbox avoids the unsafe dual write “commit database row, then hope Kafka publish succeeds.” The application commits business state and an outbox row in one database transaction; a relay publishes the outbox row and may publish it more than once. Consumers therefore still need idempotent handling.

```mermaid
sequenceDiagram
  participant API as Payment API
  participant DB as Payment database
  participant Relay as Outbox relay
  participant PaymentEvents as Kafka payment-events
  participant Proc as Payment processor
  participant PSP as Payment provider
  participant Risk as Fraud service
  API->>DB: Store payment command + outbox row in one DB transaction
  DB-->>API: Commit; command accepted
  Relay->>PaymentEvents: Publish PaymentCreated with stable eventId
  PaymentEvents-->>Relay: Broker acknowledgement
  Proc->>PaymentEvents: Consume PaymentCreated
  Proc->>PSP: Authorize with paymentId idempotency key
  PSP-->>Proc: Authorization outcome
  Proc->>PaymentEvents: Publish PaymentAuthorized or PaymentDeclined
  PaymentEvents->>Risk: Consume payment outcome for fraud analysis
```

## Fraud detection: keyed history plus current state

A fraud service can consume `payment-events`, device/login activity, and account profile changes. It may:

1. Normalize and validate events.
2. Derive a key appropriate for the rule (account, payment instrument, or device).
3. Join events to current profile or risk state.
4. Compute velocity/window features such as attempt count or amount threshold.
5. Emit an account-keyed `FraudSignal` to `fraud-signals`.
6. Route high-risk outcomes to an authorization workflow or review queue.

Kafka Streams can maintain a windowed aggregate or table-backed state; a plain consumer can also implement the logic if it manages state and recovery explicitly. Partitioning by `accountId` keeps that account's records together, but one high-volume account can become a hot partition. A join also depends on matching key/partition semantics; a customer table keyed by `customerId` does not become an account-keyed lookup automatically.

Define allowed event lateness, idempotent decision IDs, and the behavior when profile state is unavailable. For a payment decision, a late signal may be too late to block authorization but still useful for post-authorization review. Model that distinction in the event types and service workflow.

## Trading pipeline: order is scoped

For market data, a key such as `instrumentId` is a common way to preserve the partition-local order of updates for one instrument. Include source sequence numbers or other domain sequence metadata if consumers need to detect gaps or reconcile feed order. Kafka offsets order records as appended to a partition; they do not prove upstream exchange order across multiple producers or multiple partitions.

A large market-wide feed split across partitions has no single total order. If a downstream strategy requires a cross-instrument causal ordering, the application must define a sequencing/merge policy and its latency trade-off. Increasing partitions can change key placement and affects the interpretation of records across the change.

Use `trade-orders` for client instructions, `trade-executions` for fills keyed by `instrumentId`, and compacted `market-prices` for the latest quote per instrument. Keep `compliance-audit` long-retained and keyed by `entityId` when the audit design requires an immutable trail. These streams have different ordering and retention needs; do not mix low-latency execution commands with broad analytics access by accident.

## A safe Kafka-to-Kafka fraud transaction

Suppose a processor consumes payment events, writes a fraud decision, and needs to atomically save its consumed offsets with output. A transactional producer can provide that Kafka boundary:

```java
Properties consumerProperties = new Properties();
consumerProperties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
consumerProperties.put(ConsumerConfig.GROUP_ID_CONFIG, "fraud-scorer-v1");
consumerProperties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
consumerProperties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
consumerProperties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
consumerProperties.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");

Properties producerProperties = new Properties();
producerProperties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
producerProperties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
producerProperties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
producerProperties.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "fraud-worker-slot-3");

try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProperties);
     KafkaProducer<String, String> producer = new KafkaProducer<>(producerProperties)) {
    producer.initTransactions();
    consumer.subscribe(Collections.singleton("payment-events"));

    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(250));
    if (!records.isEmpty()) {
        producer.beginTransaction();
        for (ConsumerRecord<String, String> record : records) {
            FraudDecision decision = score(record.key(), record.value());
            // payment-events is keyed by paymentId; fraud-signals is keyed by accountId.
            producer.send(new ProducerRecord<>(
                "fraud-signals", decision.accountId(), decision.toJson()));
        }
        producer.sendOffsetsToTransaction(records.nextOffsets(), consumer.groupMetadata());
        producer.commitTransaction();
    }
}
```

This code demonstrates only the transaction boundary, not a production service loop. A long-running processor must classify transaction failures, abort when appropriate, handle fatal/fenced producer states, close gracefully, and ensure the transactional ID is stable per logical slot but not shared by concurrent producers. The processing is atomic for Kafka output and consumed offsets; if `score` calls an external model service with side effects, that effect is not included.

### External ledger projection: process first, commit second

For a database projection, let the database provide the deduplication boundary. The following processing fragment runs inside the poll loop of a `KafkaConsumer<String, String>` configured with `enable.auto.commit=false`; `applyOnce` must insert the event ID into an inbox/receipt table and apply the ledger mutation in the same database transaction. A unique constraint on the event ID makes a replay of the same fact a no-op; the offset is committed only after that transaction succeeds. Treat a malformed event ID as an explicit failure or quarantine case, never silently skip it and commit past it.

```java
ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(250));
for (ConsumerRecord<String, String> record : records) {
    String eventId = eventIdFrom(record.value()); // Validate; do not synthesize a new ID on retry.
    ledger.applyOnce(eventId, record.key(), record.value());
}

if (!records.isEmpty()) {
    // Persist only after every record from this poll has a durable ledger outcome.
    consumer.commitSync(records.nextOffsets());
}
```

`ledger` and `eventIdFrom` are application-owned. If the third record in a poll fails after the first two database transactions committed, the poll's offsets are not committed; the first two records may be replayed and must hit the database's idempotency constraint. For higher concurrency, track completion per partition and commit only the highest contiguous completed offset—never commit past unfinished work. This is at-least-once delivery with an idempotent external effect, not a distributed transaction between Kafka and SQL.

### Payment failure decisions

| Failure or uncertainty | Safe interpretation | Recovery direction |
| --- | --- | --- |
| Producer send future fails with a definite serialization/configuration error | The record was not successfully encoded/sent through that path. | Fix the contract/configuration; do not retry an invalid payload unchanged. |
| Producer times out after a request may have reached the broker | The caller may not know whether append succeeded. | Preserve the business event ID and retry under the producer's idempotent protocol; downstream deduplication remains necessary. |
| Ledger commits, then consumer crashes before offset commit | The payment fact can be delivered again. | Reapply through the same inbox/event-ID transaction; then commit progress. |
| Payment provider times out after a request | Provider outcome may be unknown. | Query/reconcile by the provider idempotency key before issuing a new logical payment. |
| Kafka transaction aborts | Kafka output and input offsets in that transaction are not committed as a successful unit. | Follow producer exception state; restore/re-poll from committed progress and avoid external side effects inside the assumed atomic boundary. |
| Fraud model/profile is unavailable | The risk decision is incomplete, not “low risk.” | Apply the business-approved fail-open/fail-closed/defer policy and emit an explicit outcome when safe. |

## Ledger, outbox, and reconciliation

A ledger projection often writes to a relational database. A consumer that writes a ledger row and commits a Kafka offset has a crash window between the two operations. Options include:

- Make each ledger projection update idempotent using an event ID and a uniqueness constraint.
- Store event receipt and ledger effect in one database transaction.
- Use a transactional outbox to publish events from the authoritative database.
- Run reconciliation against the authoritative payment/settlement system.

Use Kafka transactions for Kafka-to-Kafka transformations. Do not describe a database write plus Kafka offset commit as exactly once unless the destination integration truly coordinates both in one supported transaction.

## Financial safety checklist

- Distinguish requested, authorized, captured, settled, reversed, and declined facts.
- Choose partition keys based on the invariant (payment, account, instrument), and document hot-key behavior.
- Include stable event identities and deduplication policies.
- Keep amount, currency, event time, and schema version explicit.
- Configure transport security, least-privilege ACLs, data minimization, and retention.
- Match replication/acknowledgement policy to the tolerated failure model.
- Make database and provider effects idempotent or reconcile them.
- Alert on event age and decision latency, not only record-count lag.
- Test retries, rebalances, transaction aborts, replay, and external dependency outages.

## Key terms in this chapter

| Term | Meaning | First deep treatment |
| --- | --- | --- |
| Payment outcome | Authoritative fact that a payment was authorized, captured, refunded, or failed. | Chapter 32 |
| Double-entry posting | A balanced pair or set of ledger entries representing one financial transaction. | Chapter 32 |
| Reconciliation | Comparison of ledger or provider state with Kafka-derived processing outcomes. | Chapter 32 |
| Idempotency key | Stable identity used to suppress repeated execution of the same business command. | Chapter 34 |

## Anti-patterns to watch out for

- Treating a Kafka append as settlement or authorization. The payment system remains authoritative for the payment decision.
- Publishing ledger postings without a unique business event identity and balance validation. Use deterministic IDs and reconcile effects.
- Assuming Kafka transactions cover a SQL ledger or external payment provider. Add an outbox, idempotent API, or reconciliation boundary.

## Best practices

- Use `paymentId` for payment lifecycle order and `ledgerAccountId` where account-level posting order is required.
- Store monetary amounts in minor units or explicit decimal types with documented rounding.
- Minimize sensitive data and design audit retention and access controls before launch.
- Test duplicate delivery, reversal, timeout, replay, and partial downstream outage.

## Design checklist

- [ ] Is each payment fact emitted by its authoritative service?
- [ ] Are idempotency, ledger balance, and reconciliation rules explicit?
- [ ] Do topic keys preserve the required payment, account, or instrument ordering?
- [ ] Are privacy and retention requirements enforced at every consumer boundary?

## Summary

Financial Kafka systems depend on explicit authority, identity, ordering, and reconciliation. Kafka can durably distribute payment and trading events, but the application must protect ledger invariants and external side effects.

## Where to go next

For the matching retail design, see [chapter 33](33-retail-systems-by-design.md); for the mechanics behind guarantees, return to [chapter 15](15-delivery-guarantees-idempotence-and-transactions.md).
