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

# 18. Streams DSL, Processor API, and testing

The fraud score from [Chapter 17](17-kafka-streams-model.md) needs both a business rule and proof that it behaves at boundaries: a payment at the edge of a window, a duplicate, a late record, and a restarted application. Kafka Streams offers a higher-level DSL for common transformations and a lower-level Processor API when explicit control over state and forwarding is needed. The `TopologyTestDriver` exercises a built topology without a live broker.

**What you will learn**

- When to use the DSL and when to use the Processor API.
- How to make joins, grouping, and state stores explicit.
- How to write deterministic topology tests for payments and inventory.

## DSL as a composition of typed steps

The DSL starts with `StreamsBuilder.stream`, `table`, or `globalTable`. Stateless steps include filtering and mapping. Stateful steps group records, aggregate them, window them, or join tables. When an operation needs a new key, use a key-changing stage and then group by the new key; Kafka Streams may create an internal repartition topic so all records for a key reach the same task.

Supply serdes at the boundary and at grouping/join operations. If a materialized store is queried later, give it an explicit stable store name. `KStream` represents a sequence of records; `KTable` represents keyed updates whose latest value is state.

```mermaid
flowchart LR
  P[payment-events] --> S[Stream by accountId]
  S --> W[10-minute window]
  W --> A[Count payment attempts]
  A --> O[fraud-signals]
  I[inventory-levels KTable] --> J[Join]
  U[price-updates KStream] --> J
  J --> R[price recommendations]
```

## Processor API for custom state behavior

The Processor API exposes a record, a `ProcessorContext`, state-store access, forwarding, and punctuation. It is suitable for logic that does not fit the DSL cleanly, such as a custom expiry rule or state transition. The processor's work still runs within Streams tasks and should avoid blocking operations.

```java
import org.apache.kafka.streams.processor.api.FixedKeyProcessor;
import org.apache.kafka.streams.processor.api.FixedKeyProcessorContext;
import org.apache.kafka.streams.processor.api.FixedKeyRecord;

final class InventoryAlertProcessor
        implements FixedKeyProcessor<String, Long, Long> {
    private FixedKeyProcessorContext<String, Long> context;

    @Override
    public void init(FixedKeyProcessorContext<String, Long> context) {
        this.context = context;
    }

    @Override
    public void process(FixedKeyRecord<String, Long> record) {
        if (record.value() != null && record.value() < 5L) {
            context.forward(record.withValue(record.value()));
        }
    }

    @Override
    public void close() {
        // Release resources owned by this processor instance.
    }
}
```

This processor illustrates a fixed-key path for low inventory alerts; it does not reserve stock. Business reservation needs an inventory service invariant and an idempotent command boundary.

## Deterministic topology tests

`TopologyTestDriver` builds a topology in-process and lets a test create input and output topics with explicit serializers and deserializers. Tests control record timestamps, inspect output records, query local stores, and advance wall-clock time for scheduled punctuation. The driver does not run a broker, a real group coordinator, network retries, or production changelog restoration; use integration tests for those behaviors.

```java
import java.util.Properties;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Produced;

public final class InventoryTopologyTest {
    public static void main(String[] args) {
        StreamsBuilder builder = new StreamsBuilder();
        builder.stream("inventory-movements",
                Consumed.with(Serdes.String(), Serdes.Long()))
            .to("inventory-levels", Produced.with(Serdes.String(), Serdes.Long()));

        Properties properties = new Properties();
        properties.put("application.id", "inventory-projection-test");
        properties.put("bootstrap.servers", "localhost:9092");
        try (TopologyTestDriver driver = new TopologyTestDriver(builder.build(), properties)) {
            TestInputTopic<String, Long> input = driver.createInputTopic(
                "inventory-movements", Serdes.String().serializer(), Serdes.Long().serializer());
            TestOutputTopic<String, Long> output = driver.createOutputTopic(
                "inventory-levels", Serdes.String().deserializer(), Serdes.Long().deserializer());
            input.pipeInput("SKU-42|WH-1", 12L);
            if (!output.readKeyValue().value.equals(12L)) {
                throw new AssertionError("Expected the stock movement to be forwarded");
            }
        }
    }
}
```

For a real aggregation, test positive and negative movements, duplicate event IDs, out-of-order timestamps, and window boundaries. Assertions should cover both emitted records and materialized state. Close the driver to release its stores and resources.

```mermaid
sequenceDiagram
  participant Test as InventoryTopologyTest
  participant Driver as TopologyTestDriver
  participant Topology as Built topology
  participant Input as inventory-movements
  participant Output as inventory-levels
  Test->>Driver: Construct with test properties
  Test->>Input: pipeInput(sku|warehouseId, movement)
  Driver->>Topology: Process synchronously
  Topology->>Output: Emit projection record
  Test->>Output: Read and assert key/value
  Test->>Driver: Close stores and driver
```

## Key terms in this chapter

| Term | Meaning | First deep treatment |
| --- | --- | --- |
| DSL | A high-level API for composing common stream transformations. | Chapter 18 |
| Processor API | A lower-level API for explicit record processing and forwarding. | Chapter 18 |
| Topology | The connected graph of sources, processors, and sinks. | Chapter 17 |
| `TopologyTestDriver` | A deterministic in-process test harness for a Streams topology. | Chapter 18 |

## Anti-patterns to watch out for

- Testing only happy-path records. Add duplicates, late timestamps, empty values, and boundary timestamps.
- Treating `TopologyTestDriver` as a broker integration test. Add a real-cluster test for coordination, protocol, and restoration.
- Relying on implicit serdes. Specify them where the key or value type changes.
- Performing database or HTTP calls in a processor. Keep external effects behind a durable, idempotent boundary.

## Best practices

- Give materialized stores and important topology nodes stable names.
- Test state and output together, and control event time explicitly.
- Use the DSL for standard operations and the Processor API only where it improves clarity.
- Keep processors deterministic and avoid blocking work.

## Design checklist

- [ ] Are all key-changing steps followed by an intentional repartition/grouping decision?
- [ ] Are serdes explicit at every important boundary?
- [ ] Do tests include duplicate and time-boundary records?
- [ ] Are broker-level behaviors validated in a separate integration test?

## Summary

The DSL provides concise stream transformations; the Processor API exposes explicit record and state operations. `TopologyTestDriver` makes topology logic deterministic to test, while cluster coordination, network behavior, and full restoration still require integration validation.

## Where to go next

Continue with [Streams operations, rebalances, and upgrades](19-streams-operations-rebalance-and-upgrades.md) and [testing Kafka systems](36-testing-kafka-systems.md).
