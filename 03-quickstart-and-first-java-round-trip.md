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

# 3. Quickstart and first Java round trip

This chapter gives a reproducible local path from a fresh Kafka distribution to Java payment-event production and consumption. It is a learning setup, not a production cluster: a single broker has no replica to take over when it fails. Use [chapter 4](04-architecture-brokers-and-request-path.md) for node roles and KRaft, [chapter 7](07-java-producers.md) for producer design, and [chapter 8](08-consumers-groups-offsets-and-rebalances.md) for offset and group behavior.

**What you will learn**

- How to run a local KRaft broker and create a payment topic.
- How Java producer and consumer applications exchange keyed records.
- What this single-node walkthrough proves and what it cannot prove.

## What this walkthrough demonstrates

The local flow has one combined KRaft broker/controller, a three-partition `payment-events` topic, one Java producer, and one Java consumer group. It shows the client boundary and gives a place to observe keys, partitions, offsets, and commits; it does not demonstrate high availability, production security, or multi-broker replication.

```mermaid
flowchart LR
  P["Payment service<br/>Java producer"] -->|"key=payment ID"| T["payment-events<br/>3 partitions, RF=1"]
  T -->|"Fetch by partition and offset"| C["Fraud worker<br/>group=fraud-local"]
  C -->|"commit next offsets"| G["Group coordinator"]
  B["Single combined KRaft node"] --- T
```

## 1. Prepare a matching runtime

Use the Kafka distribution and Java runtime required by the release you are running. The 4.4 local broker quickstart requires Java 17 or newer. The Java client library can be used by applications targeting Java 11, but that does not lower the broker's runtime requirement. Keep the Kafka client artifact aligned with the broker release when learning; compatibility across different releases depends on the specific API versions and features in use.

The following distribution name is an example for Kafka 4.4.0; replace the version with the release you actually downloaded:

```bash
tar -xzf kafka_2.13-4.4.0.tgz
cd kafka_2.13-4.4.0
```

The source checkout can identify itself as a snapshot while a published distribution has a release number. Do not copy a snapshot version into a Maven dependency unless that artifact is available from the repository you use.

## 2. Format and start a local KRaft node

Storage formatting creates the metadata and log-directory identity for the node. Generate the cluster ID once, format a new empty directory, and keep the ID with the local environment. Do not reformat a directory that contains data you need.

```bash
KAFKA_CLUSTER_ID="$(bin/kafka-storage.sh random-uuid)"
bin/kafka-storage.sh format --standalone -t "$KAFKA_CLUSTER_ID" -c config/server.properties
bin/kafka-server-start.sh config/server.properties
```

Leave the broker running and use another terminal from the distribution directory. The sample configuration is a combined broker/controller for local learning. It is not a three-controller quorum or a replicated data cluster; a successful producer acknowledgement here cannot show broker-failure durability.

## 3. Create and inspect the topic

Create the topic explicitly so partition count and replication factor are visible rather than inherited accidentally:

```bash
bin/kafka-topics.sh --create \
  --topic payment-events \
  --bootstrap-server localhost:9092 \
  --partitions 3 \
  --replication-factor 1

bin/kafka-topics.sh --describe \
  --topic payment-events \
  --bootstrap-server localhost:9092
```

The replication factor is one only because this is a one-broker demonstration. A replication factor greater than the number of available brokers cannot be placed. In production, choose partition count and replication from throughput, key distribution, consumer parallelism, failure domains, and recovery objectives; see [Chapter 12](12-replication-isr-and-high-watermark.md) and [Chapter 30](30-monitoring-metrics-and-alerting.md).

## 4. Use the console clients

The console producer reads one line at a time; the console consumer below reads retained records from the beginning. These tools are useful for checking connectivity and topic flow, not for proving application-level schemas or exactly-once behavior.

```bash
bin/kafka-console-producer.sh \
  --topic payment-events \
  --bootstrap-server localhost:9092
```

Enter sample lines such as:

```text
payment-1001:authorized:12500:USD
payment-1002:review:3499:USD
```

In another terminal:

```bash
bin/kafka-console-consumer.sh \
  --topic payment-events \
  --from-beginning \
  --bootstrap-server localhost:9092
```

The console example does not set a domain key. The Java example below does, so repeated events for one payment can share a partition under the producer's configured serialization and partitioning behavior.

## 5. Publish payment events from Java

The value is deliberately a small teaching string, not a recommended payment schema. Real systems should define a versioned data contract, use a stable event identifier, validate data before producing, and never put sensitive card credentials in a Kafka value. See [events and data contracts](02-events-topics-partitions-keys-offsets.md) and [security](25-security-tls-sasl-acls.md).

```java
import java.util.Properties;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;

public final class PaymentPublisher {
    public static void main(String[] args) throws Exception {
        Properties properties = new Properties();
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        // The local topic has RF=1, so acks=all cannot demonstrate replica redundancy.
        properties.put(ProducerConfig.ACKS_CONFIG, "all");
        // Idempotence protects eligible producer retries, not duplicate business commands.
        properties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(properties)) {
            String paymentId = "payment-1001";
            String event = "authorized;amountMinor=12500;currency=USD";
            // Use the payment identity as the key to preserve per-payment partition locality.
            ProducerRecord<String, String> record =
                new ProducerRecord<>("payment-events", paymentId, event);

            // Wait here only to make this learning example easy to follow.
            RecordMetadata metadata = producer.send(record).get(30, TimeUnit.SECONDS);
            System.out.printf("topic=%s partition=%d offset=%d%n",
                metadata.topic(), metadata.partition(), metadata.offset());
        }
    }
}
```

Waiting on the returned future makes this demonstration easy to follow, but serially waiting for every send is usually not the throughput-oriented production pattern. `acks=all` in this single-replica topic does not create redundancy: it can only wait for the replica set that exists. Idempotence addresses eligible duplicate appends caused by producer retries; it does not deduplicate repeated business commands from an application. See [producer delivery guarantees](15-delivery-guarantees-idempotence-and-transactions.md).

## 6. Consume and commit after processing

The consumer uses the group ID `fraud-local`. Auto-commit is disabled so the example only commits after processing the returned records. The placeholder `scoreForFraud` represents application code; production scoring should have bounded execution time and explicit failure handling.

```java
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;

public final class FraudWorker {
    public static void main(String[] args) {
        Properties properties = new Properties();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, "fraud-local");
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        // Commit only after the application has completed the work for the poll.
        properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        AtomicBoolean shutdownRequested = new AtomicBoolean(false);
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(properties)) {
            Thread shutdownHook = new Thread(() -> {
                shutdownRequested.set(true);
                consumer.wakeup();
            });
            Runtime.getRuntime().addShutdownHook(shutdownHook);
            try {
                consumer.subscribe(List.of("payment-events"));
                while (!shutdownRequested.get()) {
                    // poll services group coordination as well as fetching records.
                    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                    for (ConsumerRecord<String, String> record : records) {
                        scoreForFraud(record.key(), record.value());
                        System.out.printf("processed partition=%d offset=%d%n",
                            record.partition(), record.offset());
                    }
                    if (!records.isEmpty()) {
                        // Commit next offsets after the complete returned batch succeeds.
                        consumer.commitSync(records.nextOffsets());
                    }
                }
            } catch (WakeupException e) {
                if (!shutdownRequested.get()) {
                    throw e;
                }
            } finally {
                try {
                    Runtime.getRuntime().removeShutdownHook(shutdownHook);
                } catch (IllegalStateException shuttingDown) {
                    // The JVM shutdown sequence is already running.
                }
            }
        }
    }

    private static void scoreForFraud(String paymentId, String event) {
        System.out.printf("scoring %s: %s%n", paymentId, event);
    }
}
```

`earliest` is used only when there is no valid committed offset or the current offset is out of range; it does not rewind a valid group commit on every restart. A crash after the fraud side effect but before the offset commit can replay the payment event. Make external effects idempotent and distinguish a retryable failure from a terminally rejected event. For Kafka-to-Kafka atomic output and progress, use the transaction pattern in [chapter 15](15-delivery-guarantees-idempotence-and-transactions.md).

## Compatibility and upgrade guardrails

Kafka compatibility is a set of related contracts, not one “client version” switch:

| Compatibility surface | What to check |
| --- | --- |
| Client and broker | The client must find a usable request/response API version for each operation it invokes. |
| Feature levels | Some behaviors require a cluster feature to be finalized, even if the binaries contain the implementation. |
| Metadata version | KRaft metadata records and broker/controller interoperability constrain upgrade and rollback options. |
| Record format and schemas | Application serializers and schema policy must remain compatible across producers, consumers, and replays. |
| Connect/Streams plugins | Plugin dependencies and APIs must match the runtime and client versions that load them. |
| Configuration | Defaults, valid values, deprecations, and dynamic-update support can change by Kafka release. |

This documentation generation targets the Kafka 4.4 documentation line. In this line, Kafka runs in KRaft mode; ZooKeeper mode has been removed. The release's upgrade procedure requires a supported KRaft starting point and a compatible metadata version. A cluster still in ZooKeeper mode must complete the supported migration before upgrading to 4.4. Do not treat this summary as a cluster-specific migration plan: confirm the source and target releases, feature and metadata versions, plugin compatibility, and rollback constraints before changing binaries.

For a rolling upgrade, follow the target release's exact order for binaries, feature finalization, and metadata version. A rollback of binaries is not automatically a rollback of metadata or feature levels. New metadata records may make downgrade impossible; the target release's upgrade guide is authoritative for the exact transition.

```mermaid
sequenceDiagram
  participant F as Format storage
  participant B as Local KRaft broker
  participant A as Admin CLI
  participant P as Java payment-api
  participant C as Java fraud-scorer
  F->>B: Initialize node metadata
  A->>B: Create payment-events
  P->>B: Produce keyed payment record
  C->>B: Fetch and process
  C->>B: Commit group progress
```

## Key terms in this chapter

| Term | Meaning | First deep treatment |
| --- | --- | --- |
| KRaft | Kafka's metadata consensus mode based on a replicated metadata log. | Chapter 5 |
| Bootstrap server | An initial endpoint used to discover cluster metadata. | Chapter 4 |
| Consumer group | Consumers coordinated to share partition assignments and progress. | Chapter 8 |
| Commit | Persisting a group's next position after the work is safe. | Chapter 8 |

## Anti-patterns to watch out for

- Using a one-node local broker to claim availability or durability. It has no replica to take over.
- Reusing production payment data in a local demo. Use synthetic records and non-sensitive values.
- Treating CLI output as proof that an external business side effect is atomic. The demo ends at Kafka's record and offset boundaries.

## Best practices

- Pin the client and broker versions used by the walkthrough.
- Use a unique local data directory and follow the release's storage-formatting instructions.
- Make the consumer's processing and commit order explicit.

## Design checklist

- [ ] Are the demo's topic, key, and consumer group names consistent with the business flow?
- [ ] Are local-only assumptions clearly separated from production requirements?
- [ ] Does a restart resume from a valid committed offset rather than silently replaying everything?

## Summary

The local round trip demonstrates record production, fetching, and group progress on a KRaft broker. It is an onboarding exercise, not evidence of multi-broker replication, secure deployment, or production recovery.

## Where to go next

Continue with [the protocol and record format](10-protocol-and-record-format.md) to understand what client/broker compatibility negotiates, or use the [module and package map](39-module-and-package-map.md) to navigate the rest of the book.
