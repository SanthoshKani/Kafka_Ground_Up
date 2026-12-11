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

# 9. Share groups

Some fraud signals need to be reviewed as independent work items. A classic consumer group assigns each partition to one consumer at a time. That is valuable when processing order within a partition is central, but it can leave workers unevenly busy when records have very different processing costs. A share group lets several consumers in the same group receive records from the same partition while the broker tracks record-level acquisition and acknowledgement.

`KafkaShareConsumer` is the Java client for this model. A share group is not just a consumer group with a different name: it changes assignment and progress from exclusive partition ownership to per-record work sharing. The trade-off is more flexible parallelism but less ordering across records.

**What you will learn**

- How the share model differs from a classic group.
- How acquisition locks and acknowledgements support retries.
- When to use implicit or explicit acknowledgement.
- Which operational constraints matter for fraud and retail work queues.

## Acquisition and acknowledgement

The consumer polls records, and the broker grants an acquisition lock for each delivered record. Until the record is acknowledged, released, rejected, or the lock expires, another consumer should not concurrently acquire it. A lock timeout makes abandoned work eligible for redelivery. A long-running processor must renew its acquisition when appropriate; otherwise another worker may receive the record after expiry.

`AcknowledgeType` includes `ACCEPT`, `RELEASE`, `REJECT`, and `RENEW`. `ACCEPT` marks successful work. `RELEASE` makes the record available for another attempt. `REJECT` marks it as unprocessable and does not request another delivery. `RENEW` extends an active acquisition. These are record outcomes, not a single offset commit for a whole partition.

```mermaid
stateDiagram-v2
  [*] --> Available
  Available --> Acquired: ShareFetch
  Acquired --> Accepted: ACCEPT
  Acquired --> Available: RELEASE or lock expiry
  Acquired --> Rejected: REJECT
  Acquired --> Acquired: RENEW lock
```

The broker-side share partition tracks delivery state and limits in-flight acquisitions. Durable share-group state uses `__share_group_state`; it is separate from consumer group offsets in `__consumer_offsets`. Never change the partition count of either internal topic manually.

## A Java fraud-review worker

This example uses explicit acknowledgements so a record is accepted only after the reviewer has stored the decision. The config values for the share mode are set by their documented property names because the acknowledgement-mode property is a string property in the client configuration.

```java
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import org.apache.kafka.clients.consumer.AcknowledgeType;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaShareConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

public final class FraudReviewWorker {
    private static final System.Logger LOGGER =
        System.getLogger(FraudReviewWorker.class.getName());

    public static void main(String[] args) {
        Properties properties = new Properties();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, "fraud-review");
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        properties.put("share.acknowledgement.mode", "explicit");

        try (KafkaShareConsumer<String, String> consumer = new KafkaShareConsumer<>(properties)) {
            consumer.subscribe(List.of("fraud-signals"));
            while (!Thread.currentThread().isInterrupted()) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(1));
                records.forEach(record -> {
                    try {
                        persistReview(record.key(), record.value());
                        consumer.acknowledge(record, AcknowledgeType.ACCEPT);
                    } catch (RuntimeException failure) {
                        LOGGER.log(System.Logger.Level.ERROR, "Review failed; releasing the record", failure);
                        consumer.acknowledge(record, AcknowledgeType.RELEASE);
                    }
                });
            }
        }
    }

    private static void persistReview(String accountId, String signal) {
        // Replace with an idempotent durable write keyed by the signal's event ID.
    }
}
```

The placeholder persistence method must be idempotent: a released or expired record can be delivered again. The consumer requires every polled record to be explicitly acknowledged before the next poll; production code should also decide how to classify permanent validation failures and how to bound retries. The `catch` above only illustrates the release decision—do not indiscriminately release every exception forever.

## Choosing share groups

Use share groups for independent work items with variable processing time, such as a queue of fraud investigations or price recalculation requests. Use classic consumer groups when one consumer at a time should own a partition, especially when per-key ordering and state locality are important.

The share consumer supports implicit and explicit acknowledgement modes. With explicit mode, the application calls `acknowledge` for each record before the next `poll`. With implicit mode, polling again acknowledges previously delivered records. Explicit mode makes application outcomes visible in code; implicit mode is simpler but can acknowledge work too early if the application has not completed its side effect.

`share.acquire.mode` controls acquisition behavior. The batch-optimized mode may prefetch and return more than `max.poll.records`; record-limit mode avoids prefetch and constrains returned work more tightly. Choose based on processing latency and the duration of the acquisition lock. The broker-level default record lock duration is 30 seconds; `group.share.record.lock.duration.ms` sets that default, while the `share.record.lock.duration.ms` group setting can override it within broker-configured bounds.

```mermaid
sequenceDiagram
  participant W1 as Fraud reviewer A
  participant B as Broker share partition
  participant W2 as Fraud reviewer B
  W1->>B: ShareFetch
  B-->>W1: Acquired signal S1
  W1->>B: ACCEPT(S1)
  W2->>B: ShareFetch
  B-->>W2: Acquired signal S2
  Note over W2,B: RELEASE or expired lock makes S2 eligible again
```

## Key terms in this chapter

| Term | Meaning | First deep treatment |
| --- | --- | --- |
| Share group | A group in which multiple consumers can acquire records from the same partition. | Chapter 9 |
| Acquisition lock | A time-limited broker ownership of a delivered record. | Chapter 9 |
| Acknowledge type | A record outcome such as accept, release, reject, or renew. | Chapter 9 |
| Share coordinator | The component that persists share-group state. | Chapter 16 |

## Anti-patterns to watch out for

- Assuming partition order is preserved across share consumers. Use a classic group if partition ownership and order are required.
- Acknowledging before durable work completes. A later crash loses the review while Kafka considers it complete.
- Letting the acquisition lock expire during normal processing. Size the timeout, renew long work, or reduce per-record work.
- Releasing all failures without a retry limit or poison-record path. Permanent failures can loop forever.

## Best practices

- Include a stable event ID and make the downstream write idempotent.
- Keep each acquired record's processing bounded and observable.
- Choose explicit acknowledgement for business work whose success or failure must be clear.
- Monitor share fetch, acknowledgement, delayed operation, and expired acquisition signals.

## Design checklist

- [ ] Does this workload benefit from concurrent record processing within a partition?
- [ ] Is ordering across records unnecessary or handled by the application?
- [ ] Can processing finish before the lock expires, or renew it safely?
- [ ] Are retry, rejection, and durable side-effect semantics defined?

## Summary

Share groups provide record-level work sharing with explicit delivery outcomes and time-limited acquisitions. They complement rather than replace classic consumer groups; choose them when flexible parallelism is more important than exclusive partition ownership and ordering.

## Where to go next

See [consumers and rebalances](08-consumers-groups-offsets-and-rebalances.md) for classic groups and [coordinators and internal state](16-coordinators-and-internal-state.md) for persisted share state.
