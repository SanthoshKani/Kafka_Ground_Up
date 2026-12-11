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

# 37. Troubleshooting, anti-patterns, and emergency procedures

When duplicate payment postings appear, changing retries before finding the duplicate boundary can make the incident worse. When retail inventory drifts, resetting consumer offsets may replay already-applied movements. Start with the symptom and evidence, locate the boundary, and only then choose a recovery action.

**What you will learn**

- How to triage common producer, broker, consumer, Streams, and Connect symptoms.
- Which errors are retryable, recoverable, or fatal to a producer instance.
- How to pause, capture evidence, and recover without losing business context.

## Diagnose by boundary

```mermaid
flowchart TD
  S[Business symptom] --> E[Capture event ID and topic-partition-offset]
  E --> P[Check producer result and retries]
  P --> B[Check broker, leader, ISR, and storage]
  B --> C[Check consumer assignment, position, commit]
  C --> X[Check external side effect and idempotency]
  X --> H[Choose narrow fix and verify invariant]
```

Record the exact exception, request, topic-partition, client ID, group ID, and timestamp. Compare the client's configured version with the broker version. Do not log card data, credentials, or full customer payloads while collecting evidence.

## Common symptoms

| Symptom or exception | Typical meaning | First checks |
| --- | --- | --- |
| `TimeoutException` | A request or delivery did not finish before its deadline; it does not prove the broker did not append. | Check request latency, metadata, network, buffer pressure, and delivery timeout; handle ambiguous writes idempotently. |
| `NotEnoughReplicasException` | The partition could not meet the required in-sync replica condition for the operation. | Inspect ISR, replication factor, and `min.insync.replicas`; restore replicas before lowering durability policy. |
| `RecordTooLargeException` | A record or batch exceeds a configured size limit. | Compare producer, broker, topic, and consumer fetch size limits; reduce payload or use claim-check. |
| `OffsetOutOfRangeException` | Requested position is outside the retained log range. | Inspect log start, committed offset, retention, and reset policy before seeking. |
| `ProducerFencedException` | A newer producer instance with the same transactional identity has fenced this one. | Stop the stale instance; create a new producer only after resolving ownership. |
| `OutOfOrderSequenceException` | Producer sequence ordering is invalid for the partition state. | Check in-flight requests, producer recovery, and application producer lifecycle. |
| `NotLeaderOrFollowerException` | The broker receiving the request is no longer the current leader or replica. | Refresh metadata; check controller and partition leadership transitions. |
| `LeaderNotAvailableException` | No usable partition leader is currently available. | Inspect ISR, offline partitions, broker availability, and controller state. |

An exception class does not alone prescribe a safe business retry. For example, a producer timeout can occur after an append but before the response reaches the client. A consumer's external side effect can likewise succeed before the offset commit fails.

## Emergency response

1. **Stabilize:** stop unsafe replays; pause or throttle the affected producer/consumer only under an approved runbook.
2. **Capture:** save topic and group descriptions, offsets, ISR, controller quorum state, relevant client/broker logs, and the business event IDs.
3. **Classify:** determine whether the issue is data production, replication, consumption, processing, external storage, or metadata control.
4. **Choose:** use the narrowest reversible change. Avoid changing retention, replication, or offsets while the failure boundary is unknown.
5. **Recover:** restore the required replicas or dependency, then resume processing with idempotent side effects and a bounded replay plan.
6. **Reconcile:** compare Kafka event IDs with the ledger or inventory system of record and record the recovery outcome.

```mermaid
sequenceDiagram
  participant O as On-call operator
  participant K as Kafka
  participant C as Consumer
  participant D as Business database
  O->>C: Pause affected work under runbook
  O->>K: Capture group offsets and partition health
  O->>D: Check payment or stock side effects by event ID
  O->>O: Classify duplicates, gaps, or delayed work
  O->>C: Resume with idempotent replay plan
  C->>D: Apply or deduplicate each event
  O->>O: Reconcile totals and close incident
```

For a payment duplicate incident, do not delete the duplicate Kafka record as the first response; identify whether the producer retried an ambiguous write or the consumer repeated a side effect. For inventory drift, compute the projection from the authoritative movement stream into a new projection or controlled replay path rather than editing offsets until the dashboard looks correct.

## Anti-patterns to watch out for

- Increasing retries without understanding whether the operation is idempotent.
- Committing offsets before a payment or inventory side effect is durable.
- Resetting a live group while active members can race with the change.
- Treating a healthy process or a low average lag as evidence of correct business state.
- Disabling ISR or security checks to restore traffic without a risk decision.
- Blocking consumer poll progress with unbounded network or database calls.
- Logging full payment or personal data in the incident channel.

## Key terms in this chapter

| Term | Meaning | First deep treatment |
| --- | --- | --- |
| Ambiguous outcome | A timeout where the caller cannot know whether the operation succeeded. | Chapter 37 |
| Replay | Re-reading retained records from a chosen offset. | Chapter 8 |
| Reconciliation | Comparing Kafka-derived effects with the business system of record. | Chapter 32 |
| Incident runbook | A reviewed sequence of diagnosis, safe actions, and verification. | Chapter 37 |

## Best practices

- Keep a tested runbook for offset reset, broker restart, and disaster recovery.
- Use event IDs and idempotency keys to make replay safe.
- Capture before-state and after-state for every operational change.
- Verify business totals and freshness after infrastructure reports recovery.

## Design checklist

- [ ] Is the symptom tied to a specific event and Kafka boundary?
- [ ] Is the exception's retryability verified against the client contract?
- [ ] Are offsets and external effects captured before recovery?
- [ ] Is the replay or rollback action safe and reversible?

## Summary

Troubleshooting begins with evidence and the boundary that owns the failure. Preserve state, avoid broad configuration changes, make replay idempotent, and close an incident only after reconciling Kafka progress with business effects.

## Where to go next

See [operating and recovering clusters](27-operating-and-recovering-clusters.md), [delivery guarantees](15-delivery-guarantees-idempotence-and-transactions.md), and [monitoring](30-monitoring-metrics-and-alerting.md).
