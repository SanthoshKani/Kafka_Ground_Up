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

# 11. Serialization, schemas, and data contracts

`payment-api` may represent a payment as a Java record, but Kafka stores bytes. The producer's serializer turns the key and value into bytes; a consumer's deserializer interprets those bytes. Kafka brokers understand record framing and batch metadata, not the domain meaning of a JSON field such as `amountCents`.

That boundary makes schema design a business compatibility decision. A new fraud scorer or retail projection may replay old records years after the producer that wrote them has been replaced. A contract must explain identity, time, units, optionality, and evolution rather than merely list fields.

**What you will learn**

- Where serializers and deserializers sit in the Kafka data path.
- How Connect's schema and converter model differs from client serializers.
- How to evolve finance and retail event contracts without changing their meaning.
- What Kafka does not guarantee about payload validity.

## Bytes, serializers, and converters

The `Serializer<T>` and `Deserializer<T>` interfaces are client-side transformations. Built-in serializers include byte-array, string, integer, long, and floating-point variants. A `Serde<T>` combines a serializer and deserializer and is commonly passed to Kafka Streams operations. Choose the key encoding carefully: partitioning uses serialized key bytes, so changing a key serializer can change which partition receives a given logical key.

Kafka Connect has its own data model: `Schema` describes a field's type and optionality, and `Struct` carries schemaful values. A `Converter` maps between Connect's internal representation and bytes. `JsonConverter` can encode schemaful or schemaless JSON depending on its configuration. These are not interchangeable with client `Serializer` classes.

Avro, Protobuf, and JSON Schema are common ecosystem formats. Kafka's core broker does not provide a schema registry; integrations may be supplied by separate products or libraries. A producer and consumer still need a shared compatibility policy and a mechanism to resolve schema identity.

```mermaid
flowchart LR
  D[PaymentEvent Java object] --> S[Serializer]
  S -->|key and value bytes| R[Kafka record batch]
  R --> B[Broker stores bytes and record metadata]
  B --> C[ConsumerRecord bytes]
  C --> DS[Deserializer]
  DS --> A[FraudScorer domain object]
```

## Design an evolvable event envelope

A practical event envelope includes a stable `eventId`, `eventType`, schema version, `occurredAt` timestamp, source service, and domain payload. Treat an event as a fact that has happened, not an instruction to perform an action. A command can be rejected; an event is an immutable statement of an outcome.

Use explicit units and time semantics. Represent payment amounts as integer minor units with an ISO currency code, or a documented decimal representation. Use UTC instants for timestamps and distinguish event time from the broker's append time. Avoid ambiguous local time and floating-point money.

For evolution, adding an optional field with a well-defined default is usually safer than changing the meaning or type of an existing field. Removing a field, renaming it, or changing units requires a migration plan. Compatibility is determined by the actual serialization format and readers, not by the fact that both payloads are valid JSON.

```mermaid
sequenceDiagram
  participant P as payment-api
  participant K as payment-events
  participant F as fraud-scorer
  participant L as ledger-service
  P->>K: PaymentCaptured v1 (eventId, paymentId, amountMinor, currency)
  K-->>F: bytes decoded with compatible reader
  K-->>L: same durable event, independent group
  Note over P,L: v2 may add a new optional field without changing prior field meaning
```

## A typed Java payment event

The example deliberately keeps serialization visible with a string representation. A production system should define a versioned encoding and test it against all deployed readers. Money stays in integer cents, and a stable `paymentId` is the record key.

```java
import java.util.Properties;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

record PaymentCaptured(String eventId, String paymentId, long amountCents,
                       String currency, String occurredAt, int schemaVersion) {}

final class PaymentEventPublisher implements AutoCloseable {
    private static final ObjectMapper JSON = new ObjectMapper();
    private final KafkaProducer<String, String> producer;

    PaymentEventPublisher() {
        Properties properties = new Properties();
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        producer = new KafkaProducer<>(properties);
    }

    void publish(PaymentCaptured event) throws JsonProcessingException {
        String value = JSON.writeValueAsString(event);
        producer.send(new ProducerRecord<>("payment-events", event.paymentId(), value));
    }

    @Override public void close() {
        producer.close();
    }
}
```

The example uses Jackson's `ObjectMapper` to encode the record rather than concatenating JSON strings; include Jackson as an application dependency. The topic does not validate the JSON, the currency, or the relationship between event type and value shape. A complementary retail contract for `PriceUpdated` should include `sku`, `priceMinor`, `currency`, `effectiveAt`, and an event ID, with tests for both old and new readers.

## Key terms in this chapter

| Term | Meaning | First deep treatment |
| --- | --- | --- |
| Serializer | Converts an application object to bytes for a Kafka record. | Chapter 11 |
| Deserializer | Converts record bytes to an application object. | Chapter 11 |
| Serde | A paired serializer and deserializer used by Streams. | Chapter 17 |
| Schema | A description of the fields and types in a structured value. | Chapter 11 |
| Converter | A Kafka Connect component mapping Connect data to and from bytes. | Chapter 20 |

## Anti-patterns to watch out for

- Treating JSON validity as schema compatibility. Validate contracts in producer and consumer tests.
- Changing the meaning of an existing field in place. Add a new field or event version and migrate readers.
- Using a mutable business key as the Kafka key. Partition placement and per-key order can shift.
- Encoding money as `double`. Use minor units or explicit decimal semantics.

## Best practices

- Include stable event identity, type, schema version, source, and UTC event time.
- Document units, nullability, defaults, and compatibility expectations.
- Test old-reader/new-writer and new-reader/old-writer combinations where required.
- Keep the partition key stable across compatible schema versions.

## Design checklist

- [ ] Can a reader identify and validate the event version?
- [ ] Are units, currency, nullability, and time semantics explicit?
- [ ] Will a serializer change alter the key bytes or partition assignment?
- [ ] Are compatibility and replay tests part of release acceptance?

## Summary

Kafka persists serialized bytes and record metadata; it does not enforce domain schemas. Reliable replay therefore depends on explicit contracts, stable keys, unambiguous units, and tested schema evolution across all consumers.

## Where to go next

Continue with [replication and ISR](12-replication-isr-and-high-watermark.md) for broker durability and [Kafka Connect](20-kafka-connect-architecture-and-development.md) for the separate Connect data model.
