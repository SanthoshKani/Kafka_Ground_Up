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

# 30. Monitoring, metrics, and alerting

Kafka performance is an end-to-end property. A broker can be healthy while the payment processor is blocked on a database; a consumer can have low record-count lag while processing stale records; a producer can be fast while a downstream inventory projection is not.

**What you will learn**

- How to observe producers, brokers, partitions, consumers, Streams, Connect, and downstream systems together.
- Why record-count lag alone does not measure customer-facing freshness.
- How to create actionable alerts and run failure drills for finance and retail.

## Observe each boundary

| Layer | Questions to answer | Example signals |
| --- | --- | --- |
| Producer | Are sends succeeding, batching, and meeting latency targets? | Send rate, request latency, retry/error rates, buffer pressure, compression ratio. |
| Broker/network | Are requests served or throttled? | Request queue/latency, bytes in/out, network errors, quota throttle time. |
| Partition/replication | Are leaders and followers healthy? | ISR changes, under-replicated partitions, leader distribution, append/fetch rates. |
| Consumer group | Is the group assigned and progressing? | Lag by partition, record age, poll cadence, rebalance frequency, commit failures. |
| Streams | Are tasks processing and state restoring? | State transitions, task errors, commit/restore time, changelog growth. |
| Connect | Are source/sink tasks moving records safely? | Task status, source offsets, sink retries, failed records, worker availability. |
| Downstream service | Are business effects durable and fresh? | Database latency/errors, queue depth, idempotency conflicts, projection age. |

Names and availability of specific metrics differ by client, component, release, and instrumentation. Define metric meanings from the exact source/version and avoid treating one aggregate number as proof of end-to-end correctness.

```mermaid
flowchart LR
  Event["Payment or inventory event"] --> Producer["Producer result + latency"]
  Producer --> Broker["Broker request + quota signals"]
  Broker --> Partition["Leader / ISR / log boundaries"]
  Partition --> Consumer["Group position + commit + age"]
  Consumer --> Effect["Fraud decision / stock projection"]
  Producer -. correlate by event ID .-> Effect
  Partition -. correlate by topic-partition-offset .-> Effect
```

Operational observability should follow a business event across boundaries. Kafka's topic/partition/offset and an application event ID answer different correlation questions; protect personal and payment data while instrumenting the path.

## Lag, age, and business freshness

Record-count lag estimates how many offsets separate a consumer progress point from some end boundary. It does not answer how old the oldest unprocessed business event is, whether offsets were committed before work completed, or whether the group is making progress.

For fraud, track event age from payment occurrence to decision, not just queue depth. For retail inventory, track how stale the projection is relative to the authoritative stock changes. A small lag on a slow partition may be more critical than a large lag on an intentionally delayed analytics group.

Correlate per-partition values. One hot account, product, or instrument can dominate a single partition while the topic-wide average appears healthy. Rebalance time and downstream call latency should be visible next to lag.

### Java: compare committed progress with a log-end snapshot

An operator can use `Admin` to compare each committed group offset with the partition's latest log offset. This is a snapshot for diagnosis, not a continuously consistent measurement: partitions can advance between requests, and it is not interchangeable with every consumer lag metric.

```java
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

static void reportCommittedOffsetGap(Admin admin, String groupId, String topic)
        throws Exception {
    Map<TopicPartition, OffsetAndMetadata> committed =
        admin.listConsumerGroupOffsets(groupId)
            .partitionsToOffsetAndMetadata()
            .get(10, TimeUnit.SECONDS);

    Map<TopicPartition, OffsetSpec> endRequests = new HashMap<>();
    committed.keySet().stream()
        .filter(partition -> partition.topic().equals(topic))
        .forEach(partition -> endRequests.put(partition, OffsetSpec.latest()));

    if (endRequests.isEmpty()) {
        System.out.println("No committed offsets found for the selected topic");
        return;
    }

    Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> logEnds =
        admin.listOffsets(endRequests).all().get(10, TimeUnit.SECONDS);
    for (TopicPartition partition : endRequests.keySet()) {
        OffsetAndMetadata groupOffset = committed.get(partition);
        ListOffsetsResult.ListOffsetsResultInfo logEnd = logEnds.get(partition);
        if (groupOffset == null || logEnd == null) {
            System.out.println(partition + ": offset unavailable");
        } else if (logEnd.offset() < groupOffset.offset()) {
            System.out.println(partition + ": committed position is beyond current log end");
        } else {
            long committedGap = logEnd.offset() - groupOffset.offset();
            System.out.printf("%s: committed-offset gap=%d%n", partition, committedGap);
        }
    }
}
```

Pass an already configured, lifecycle-managed `Admin` instance. The displayed value is `log end offset - committed next offset` for the selected topic. It does not prove that records have been processed, measure event age, or necessarily match a metric based on current position, high watermark, or last stable offset. Treat a negative comparison as a truncation/out-of-range investigation, not as zero lag.

## Capacity begins with workload shape

Estimate:

- Peak and sustained records/second and bytes/second, separately.
- Average and tail record/batch sizes, including headers and serialization overhead.
- Key skew and hot-key concentration.
- Retention duration, replication factor, compression, and local/remote storage policy.
- Consumer processing cost and downstream service capacity.
- Recovery time after a broker, consumer, or external dependency outage.
- Burst size and acceptable producer/consumer latency.

Partition count constrains parallelism and spreads storage/leadership, but excessive partitions add metadata, file/index, recovery, and coordination overhead. Replication multiplies storage and network traffic. Compression changes CPU and byte costs. Measure representative workloads rather than multiplying a single average rate into a simplistic capacity promise.

## Tuning as a hypothesis test

Before changing a setting:

1. State the observed bottleneck and affected layer.
2. Identify a metric or profile that supports the diagnosis.
3. Form one narrow hypothesis (for example, small batches are increasing request overhead).
4. Change one related parameter in a controlled environment.
5. Compare throughput, tail latency, memory, CPU, errors, and downstream effects.
6. Keep or revert based on the target objective.

Examples of misleading shortcuts:

- High lag does not automatically mean “add partitions”; first check processing throughput, skew, and downstream blocking.
- Producer timeouts do not automatically mean “increase retries”; distinguish metadata, buffer, broker, and delivery deadlines.
- Slow reads do not automatically mean “increase fetch size”; check payload, storage, network, consumer work, and broker throttling.
- High CPU does not automatically mean “change garbage collector”; profile the actual process.

## Useful operational scenarios

### Fraud pipeline delay

Compare producer send rate, payment-events partition age, group assignment/rebalance events, and fraud-service decision latency. If one account key is overrepresented, more consumers cannot split that partition's ordered work. Consider whether the ordering invariant is too coarse, whether downstream calls block, or whether a separate aggregate can be safely parallelized.

### Inventory projection drift

Measure source connector offsets, topic append progress, consumer-group positions, database write throughput, and end-to-end time from inventory change to queryable projection. Replays can repeat writes, so verify idempotency before resetting offsets.

### Trading event throughput

Track per-instrument partition rates and batch/compression behavior. If one instrument is exceptionally hot, key-based ordering pins it to one partition. Distributing that instrument across partitions requires an explicit sequence/reconstruction design; it is not a transparent partition-count tweak.

## Failure drills and runbooks

Test a consumer restart, a group rebalance, a broker loss, an ISR shrink, transaction abort, downstream outage, and retained-data boundary. Capture the expected alert, recovery action, and data-integrity check. Run destructive operations only in a controlled, approved environment.

Monitoring should answer “what changed?” and “which boundary is failing?” Logs should carry identifiers that help correlate a record's topic/partition/offset and business event ID, but must not expose sensitive payment or customer data.

```mermaid
flowchart LR
  P["Producer success and latency"] --> B["Broker request and quota signals"]
  B --> R["Replication and partition health"]
  R --> C["Consumer lag and record age"]
  C --> D["Downstream durable effect"]
  D --> F["Business freshness objective"]
  F --> A{"Objective breached?"}
  A -->|yes| Alert["Page with affected topic, partition, and service"]
  A -->|no| Observe["Continue trend and capacity review"]
```

## Key terms in this chapter

| Term | Meaning | First deep treatment |
| --- | --- | --- |
| Lag | Difference between a selected log boundary and a consumer's progress. | Chapter 8 |
| Record age | Elapsed time since an event occurred or was appended, depending on the chosen timestamp. | Chapter 30 |
| Throughput | Records or bytes processed per unit time. | Chapter 28 |
| SLO | Measurable service objective such as payment decision freshness. | Chapter 30 |

## Anti-patterns to watch out for

- Alerting only on record-count lag. A few old records can violate a freshness objective while the count remains low.
- Treating broker health as proof that fraud decisions or inventory updates are current. Measure the business effect end to end.
- Tuning a metric without recording a baseline and a success criterion. Compare equivalent workloads and rollback if the objective worsens.

## Best practices

- Track errors, latency, throughput, lag, record age, rebalances, and downstream durability at the relevant boundaries.
- Tag observations with topic, partition, consumer group, and business event identity where safe.
- Redact sensitive payment/customer data from logs and metric labels.
- Run planned failure drills and retain runbooks with measurable recovery evidence.

## Design checklist

- [ ] Does each critical pipeline have a business freshness objective?
- [ ] Are both Kafka-side and downstream service signals correlated?
- [ ] Do alerts identify an actionable owner and diagnostic boundary?
- [ ] Have dashboards and alerts been tested during failure drills?

## Summary

Useful monitoring connects client and broker signals to the freshness of the business result. Lag, throughput, and availability are separate measurements; alerting should expose the boundary that is failing without leaking sensitive data.

## Where to go next

For use-case-specific reliability and architecture, continue with [financial systems](32-financial-systems-by-design.md) and [retail systems](33-retail-systems-by-design.md).
