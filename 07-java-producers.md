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

# 7. Java producers

A Java producer accepts application objects and publishes serialized records. The producer client owns metadata discovery, partition selection, batching, network requests, retries, and response callbacks. A good application design still has to choose the event contract, key, acknowledgement policy, failure response, and lifecycle.

**What you will learn**

- How `KafkaProducer` serializes, partitions, batches, and sends records.
- How acknowledgements, idempotence, retries, and delivery deadlines affect payment publication.
- How to handle asynchronous outcomes and close a producer safely.

## Producer path

```mermaid
sequenceDiagram
  participant App as Payment service
  participant KP as KafkaProducer
  participant RA as RecordAccumulator
  participant S as Sender / NetworkClient
  participant B as Partition leader
  App->>KP: send(ProducerRecord)
  KP->>KP: metadata + serialize + partition
  KP->>RA: append to partition batch
  KP-->>App: Future / callback registration
  RA->>S: ready batch
  S->>B: Produce request
  B-->>S: Produce response
  S-->>App: callback / future completion
```

The public `send` method is asynchronous in the normal case: it enqueues work and returns a future. It can still block while obtaining metadata or buffer memory, bounded by producer settings such as `max.block.ms`. Some errors are thrown by `send()` itself; others complete the future exceptionally or reach the callback. Applications must handle both categories.

## Write a keyed payment event

This example uses `StringSerializer` to keep the boundary visible. A production event format should have an explicit schema and version policy; Kafka does not validate JSON or infer the Java type from serialized bytes. Monetary values should be represented as integer minor units (for example cents) or a documented decimal format.

```java
import java.nio.charset.StandardCharsets;
import java.util.Properties;
import java.util.concurrent.Future;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.StringSerializer;

public final class PaymentPublisher implements AutoCloseable {
    private final KafkaProducer<String, String> producer;

    public PaymentPublisher(String bootstrapServers) {
        Properties properties = new Properties();
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        properties.put(ProducerConfig.CLIENT_ID_CONFIG, "payment-authorizer");
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.put(ProducerConfig.ACKS_CONFIG, "all");
        properties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        this.producer = new KafkaProducer<>(properties);
    }

    public Future<RecordMetadata> publish(String paymentId, String eventJson, String traceId) {
        ProducerRecord<String, String> record =
            new ProducerRecord<>("payment-events", paymentId, eventJson);
        record.headers().add(new RecordHeader("trace-id", traceId.getBytes(StandardCharsets.UTF_8)));
        return producer.send(record);
    }

    @Override
    public void close() {
        producer.close();
    }
}
```

The example assumes the topic and security configuration are managed separately. `acks=all` requests the strongest normal producer acknowledgement mode, subject to the partition's current ISR and `min.insync.replicas`; it does not mean every assigned replica has synchronously flushed to physical media. Idempotence protects eligible producer retries from duplicate appends within Kafka's producer protocol. It does not make a payment command idempotent across a client retry, database update, or payment-provider call. See [replication](12-replication-isr-and-high-watermark.md) and [transactions](15-delivery-guarantees-idempotence-and-transactions.md).

## Keys and partition selection

Partition choice determines both locality and load:

1. An explicitly supplied partition is used, subject to validation and metadata.
2. Otherwise, a configured custom partitioner can choose the partition.
3. With the common built-in keyed path, serialized key bytes select a partition.
4. For keyless records, built-in partitioning can use sticky batching and available partition information; it is not necessarily a simple round-robin per record.

Use `paymentId` when payment lifecycle events must share one partition. Use `instrumentId` when the required order is per instrument. This choice does not create ordering across instruments or partitions. A hot payment account or dominant product key can overload one partition; distributing one entity across partitions trades away its simple partition-local order.

If a topic's partition count changes, future key mapping may change. Existing records do not move, so a system that relies on per-key order needs a migration or downstream reconciliation plan. Changing key serialization can have the same placement consequence.

## Batching, compression, and backpressure

The producer accumulates records by topic-partition in `RecordAccumulator`; the background `Sender` drains ready batches and sends them to broker leaders. `batch.size` is a target batch capacity, not a guarantee of full batches. `linger.ms` allows a batch to wait briefly for additional records. Compression is applied at the batch level, where repeated fields across records can improve compression.

These are trade-offs, not universal tuning rules:

- Larger batches can improve network efficiency and compression, while increasing memory use and waiting time.
- More linger can improve batching at low traffic, while adding latency.
- More producer buffering absorbs short bursts, but cannot compensate for a sustained producer rate above the cluster's drain rate.
- Compression saves bytes at a CPU cost; benchmark the event payloads and codec used in the real workload.

When buffers fill, producer sends can block up to the configured bound and fail. Treat that as backpressure and an operational signal, not as a reason to raise buffers indefinitely.

## Asynchronous callbacks

Callbacks are a throughput-friendly way to observe completion, but should stay short. Kafka invokes producer callbacks on an I/O thread in normal paths; blocking database work, `flush()`, or expensive computation in the callback can stall progress for unrelated sends. Hand off non-trivial work to an application-owned bounded executor or queue.

```java
producer.send(record, (metadata, error) -> {
    if (error != null) {
        failedPayments.offer(new FailedPublish(paymentId, error));
        return;
    }
    acknowledgements.record(metadata.topic(), metadata.partition(), metadata.offset());
});
```

The failure queue must itself be bounded and have an explicit overflow policy. A callback is not a durable retry queue. Do not blindly resend when the result is uncertain; the broker may have appended a record even if the client lost the response. Idempotent producer sequencing addresses eligible client retries, while application-level `eventId` deduplication handles broader duplicate submission paths.

Use a future and wait only where the business path genuinely needs the outcome before continuing. A timeout while waiting on `Future.get` does not cancel the underlying send or prove it failed.

## Configuration and lifecycle

Configure at least bootstrap addresses and key/value serializers. Set an informative `client.id` for observability. Choose acknowledgement, idempotence, delivery timeout, batching, security, and transaction settings based on the correctness and latency requirements. Defaults vary across releases; consult the client configuration for the deployed version rather than copying values from a book.

Create producers at an application lifecycle boundary and reuse them; `KafkaProducer` is thread-safe. Close it once new events stop being admitted so the client can complete or fail outstanding sends. Avoid creating a producer per record or per short-lived request.

For deterministic synchronous publication, use the result:

```java
RecordMetadata metadata = producer.send(record).get();
```

This blocks the caller until success/failure, limiting concurrency and throughput if done for every event. If the caller is interrupted, preserve the interrupt status when catching `InterruptedException`. If the result fails, inspect the cause and apply a deliberate recovery policy.

## Producer failure checklist

- Is the failure thrown from `send`, delivered to its callback/future, or reported later during close?
- Is the error transient, fatal, authorization-related, serialization-related, or an uncertain timeout?
- Could retrying the business command create a second payment/order even if Kafka producer retries are idempotent?
- Does the key capture the entity whose ordering matters?
- Is an event retained long enough for recovery, reconciliation, and consumer outages?
- Are callback and failure-handling queues bounded and monitored?
- Are serializers compatible with all records the consumers can replay?

```mermaid
flowchart LR
  E["PaymentAuthorized"] --> S["Key/value serializers"]
  S --> P["Partitioner selects payment-events partition"]
  P --> A["RecordAccumulator batches by partition"]
  A --> N["Sender sends Produce request"]
  N --> L["Partition leader appends"]
  L --> R["Callback receives success or failure"]
```

## Key terms in this chapter

| Term | Meaning | First deep treatment |
| --- | --- | --- |
| Serializer | Converts a Java key or value to bytes. | Chapter 11 |
| Partitioner | Selects the destination partition for a record. | Chapter 7 |
| Idempotence | Producer protocol behavior that prevents retry duplicates within its supported scope. | Chapter 15 |
| Delivery timeout | Upper bound on the time allowed for batching, requests, and retries. | Chapter 7 |

## Anti-patterns to watch out for

- Ignoring the send result. A callback or future is where the application learns whether a write succeeded.
- Blocking on every send without need. It prevents batching and can limit throughput; use asynchronous sends with bounded in-flight application work.
- Retrying a failed business operation without an idempotency key. Kafka producer idempotence does not make an external payment API idempotent.

## Best practices

- Key payment lifecycle records by stable `paymentId` and use consistent serialization.
- Use a deliberate acknowledgement and idempotence policy, and handle delivery failures explicitly.
- Bound producer memory and outstanding work, then measure batch size, latency, and error rates.

## Design checklist

- [ ] Is the key aligned with the required order boundary?
- [ ] Is the callback non-blocking and does it surface errors?
- [ ] Are producer shutdown and flush behavior defined?
- [ ] Are duplicates outside Kafka's producer protocol handled by event identity?

## Summary

The producer client owns serialization, partition selection, batching, retries, and network delivery. Applications still own stable event identity, business-level idempotency, and explicit handling of asynchronous failures.

## Where to go next

The next boundary is broker-side replication: [chapter 12](12-replication-isr-and-high-watermark.md) explains why an acknowledgement is tied to leader and replica state rather than a simple write-to-disk switch.
