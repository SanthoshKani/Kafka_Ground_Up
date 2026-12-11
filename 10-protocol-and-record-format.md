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

# 10. The protocol and record format

An application uses Kafka's Java API; a Kafka client uses a versioned binary protocol to communicate with a broker. These are related but distinct interfaces. The protocol is not a JSON/HTTP API, and application code should not build Kafka frames itself. This chapter follows a retail `OrderPlaced` event from `ProducerRecord` to a broker log and back to a consumer.

**What you will learn**

- How a Java event becomes serialized record bytes, a record batch, and a versioned protocol request.
- What request framing and API-version negotiation accomplish.
- Why applications should use Kafka clients instead of building protocol frames.

## One event, several representations

The word “message” is often used informally for an application event, a protocol request, or an encoded record batch. Keep these layers distinct:

| Layer | Example | Owner |
| --- | --- | --- |
| Domain event | `OrderPlaced(orderId, sku, quantity)` | Application contract |
| Java record | `ProducerRecord<String, byte[]>` with key, value, timestamp, and headers | Client API |
| Serialized bytes | UTF-8 key plus application-defined value bytes | Serializer/converter |
| Record batch | Encoded records with batch metadata and optional compression | Kafka record format |
| Produce request | Versioned request containing partition-indexed record sets | Kafka broker protocol |
| Log segment | Persistent sequence of batches, indexes, and metadata | Broker storage |

```mermaid
sequenceDiagram
  participant App as Order application
  participant Client as Java producer
  participant Broker as Broker protocol handler
  participant Log as Partition log
  participant Reader as Consumer
  App->>Client: ProducerRecord(key, value, headers)
  Client->>Client: Serialize, choose partition, batch records
  Client->>Broker: Versioned Produce request
  Broker->>Log: Validate and append batch
  Log-->>Broker: Append result / replication progress
  Broker-->>Client: Versioned response with correlation ID
  Client-->>App: Future or callback completion
  Reader->>Broker: Versioned Fetch request
  Broker->>Reader: Record batches allowed by read boundary
  Reader->>Reader: Decode records and deserialize key/value
```

The diagram omits retries, quotas, authorization, leader changes, throttling, transaction markers, and error branches. Those behaviors depend on API version, configuration, and cluster state.

## Request framing and version negotiation

A Kafka request travels over a persistent TCP connection. TCP is a byte stream, so the receiver must assemble a complete frame; one socket read is not necessarily one complete request.

```text
Request:  int32 frame-size | request-header | API-specific body
Response: int32 frame-size | response-header | API-specific body
```

The frame-size prefix counts bytes after the prefix. The request header identifies the API key, API version, correlation ID, and client ID according to that API's header version. The response echoes the correlation ID so the client can match an asynchronous response to its in-flight request.

The client bootstraps through one or more configured broker addresses, retrieves cluster metadata, and routes requests to the current leader or coordinator as needed. `ApiVersions` lets the client and broker negotiate the usable version for each operation. Each API's version controls its schema and may also select behavior; it is not merely a global “protocol generation.” Flexible versions add compact encodings and tagged fields, but the exact rules are API- and version-specific.

TLS and SASL sit at the connection/authentication boundary: TLS protects a configured connection, and SASL performs an authentication exchange when selected. Authorization is checked separately for the requested resource and operation. A protocol error such as unsupported version or authorization failure is not the same as a TCP framing failure.

## API requests and record payloads

Produce, Fetch, Metadata, ApiVersions, OffsetCommit, OffsetFetch, group coordination, transactions, share-group operations, and administrative APIs are separate protocol operations. A Java API call can cause more than one network operation: for example, the producer may need metadata before routing a send, and a consumer group subscription includes group coordination as well as fetches.

The broker request body is not the event schema. A Produce request carries record batches organized by topic and partition. The broker routes each partition's data to its leader and responds with per-partition outcomes. A Fetch response returns batches subject to the partition's readable boundary and the consumer's isolation level.

```java
import java.nio.charset.StandardCharsets;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.StringSerializer;

public final class OrderPublisher {
    public static void main(String[] args) throws Exception {
        Properties properties = new Properties();
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "broker-1:9092,broker-2:9092");
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(properties)) {
            String orderId = "order-2048";
            // The key controls partition locality; the header is separate tracing metadata.
            ProducerRecord<String, String> record =
                new ProducerRecord<>("order-events", orderId, "placed;sku=sku-84;quantity=2");
            record.headers().add(new RecordHeader(
                "event-id", "evt-7e2".getBytes(StandardCharsets.UTF_8)));

            // This wait exposes the broker response in the example; it is not required for every send.
            RecordMetadata metadata = producer.send(record).get(30, TimeUnit.SECONDS);
            System.out.printf("partition=%d offset=%d%n", metadata.partition(), metadata.offset());
        }
    }
}
```

The key groups events for one order under the producer's partitioning behavior; the header carries a separate event identifier for tracing. This example shows an API caller, not wire construction. The producer serializes the key/value, selects a partition, batches data, negotiates protocol versions, and handles the broker response. A successful future reports the result according to producer configuration; it is not confirmation that a sink or downstream business service has finished processing the order.

## Record batches and records

The default modern record representation groups records in a **record batch**. Kafka uses batches for produce/fetch transfer, local log storage, replication, and compression. A record's key, value, timestamp, and ordered headers are encoded inside the batch; producer identity and sequence metadata can support idempotence and transactions.

For the default modern record-batch format (magic v2), a fixed 61-byte header precedes the variable record data. These offsets are relative to the start of the batch:

| Field | Byte offset | Width | Why it matters |
| --- | ---: | ---: | --- |
| Base offset | 0 | 8 | First logical offset represented by the batch |
| Batch length | 8 | 4 | Number of following batch bytes |
| Partition leader epoch | 12 | 4 | Leadership history used during replica reconciliation |
| Magic | 16 | 1 | Record-batch format version |
| CRC32C | 17 | 4 | Checksum over batch content beginning with attributes |
| Attributes | 21 | 2 | Compression and timestamp/transaction/control flags |
| Last offset delta | 23 | 4 | Last record offset relative to the base offset |
| Base timestamp | 27 | 8 | Timestamp base for per-record deltas |
| Maximum timestamp | 35 | 8 | Greatest timestamp in the batch |
| Producer ID | 43 | 8 | Idempotent/transactional producer identity when present |
| Producer epoch | 51 | 2 | Producer incarnation/fencing metadata |
| Base sequence | 53 | 4 | Producer sequence base for retry ordering |
| Record count | 57 | 4 | Number of encoded records following the header |

Each modern record then encodes a variable-length body: record attributes, timestamp and offset deltas, nullable key/value lengths and bytes, and an ordered header list. Batch compression, transactional/control flags, and producer metadata live at the batch boundary; application schemas do not. Older record formats have different layouts, so never parse a historical log with only the modern batch layout.

The protocol and record implementation separates the byte-format responsibilities: `DefaultRecordBatch` describes modern batch fields, `DefaultRecord` encodes individual records, and `MemoryRecordsBuilder` constructs batches. The Producer's `RecordAccumulator` batches by topic-partition; the broker's `KafkaApis`, `ReplicaManager`, `Partition`, and `UnifiedLog` take the produce request through validation and append. These names are implementation landmarks, not stable application APIs.

| Concept | Meaning | Common confusion |
| --- | --- | --- |
| Application key/value | Serialized business identity and payload | Kafka does not infer a business schema from the bytes |
| Header | Ordered key/byte-value metadata on a record | Not a substitute for the event's primary key or schema |
| Batch | Encoded collection with shared metadata/attributes | Not the same thing as one API request |
| Offset | Logical position in one partition | Not a byte index or a topic-wide global sequence |
| Timestamp | Producer- or broker-associated record time under topic policy | Not a total ordering guarantee |
| Correlation ID | Request/response matching token | Not an event ID and not persisted as a record identity |

Null and empty are different. A null value is often used as a tombstone in a compacted topic; a zero-length byte array is a value. Duplicate header names are permitted, and header order is retained. The broker treats application values as bytes; producers and consumers must agree on serialization and schema evolution. See [events and keys](02-events-topics-partitions-keys-offsets.md), [storage](13-log-segments-retention-and-compaction.md), and [extending Kafka systems](35-extending-kafka.md).

## Compatibility and implementation boundaries

The protocol schemas are the authority for exact field order, valid API versions, field version ranges, nullability, and tags in a particular checkout. Generated message classes are derived from those schemas. A client chooses a request version within its supported range and the broker's advertised range; feature levels and metadata versions can impose additional gates.

When diagnosing a wire or compatibility issue, trace one operation in this order:

1. Identify the public Java method and its documented contract.
2. Identify the protocol API key and selected version.
3. Check that version's request/response schema and common-header versions.
4. Follow client routing and the corresponding broker handler.
5. Inspect the error mapping and focused tests for the exact condition.

```mermaid
flowchart TD
  App["payment-api domain event"] --> Client["ProducerRecord"]
  Client --> Ser["Serializer creates key/value bytes"]
  Ser --> Batch["RecordBatch with offsets and attributes"]
  Batch --> Req["Versioned Produce request"]
  Req --> Handler["Broker request handler"]
  Handler --> Log["Partition log"]
  Log --> Fetch["Versioned Fetch response"]
  Fetch --> Deser["Consumer deserializer"]
  Deser --> Domain["fraud-scorer event"]
```

## Key terms in this chapter

| Term | Meaning | First deep treatment |
| --- | --- | --- |
| API key | Protocol identifier selecting the request/response family. | Chapter 10 |
| API version | Version of a protocol request schema negotiated by client and broker. | Chapter 10 |
| Record batch | Encoded group of records with shared batch metadata. | Chapter 10 |
| Frame | Length-delimited request/response bytes exchanged over a connection. | Chapter 10 |

## Anti-patterns to watch out for

- Constructing protocol frames in application code. Use the supported Java client, which owns negotiation and compatibility.
- Treating a record batch as one domain event. A batch can contain multiple records and uses storage/protocol metadata.
- Assuming compatible API versions imply compatible business schemas. Validate application payload contracts separately.

## Best practices

- Keep client APIs, protocol schemas, record format, and domain payloads as distinct layers.
- Use protocol definitions and tests to investigate wire-level behavior.
- Interpret offsets and timestamps according to their record and partition semantics.

## Design checklist

- [ ] Does the application use supported client APIs rather than wire internals?
- [ ] Are producer and consumer serializers compatible?
- [ ] Is the distinction between protocol compatibility and data-contract compatibility clear?

## Summary

Kafka clients exchange versioned binary requests carrying record batches; the broker validates and routes those batches to partition logs. Protocol negotiation protects client/broker communication, but it does not define the business meaning of serialized values.

## Where to go next

The complete set of protocol fields and error paths is much larger than this learning chapter. The standalone book explains layers and representative flows rather than reproducing every versioned schema or every broker branch. Continue with [serialization and data contracts](11-serialization-schemas-and-data-contracts.md).
