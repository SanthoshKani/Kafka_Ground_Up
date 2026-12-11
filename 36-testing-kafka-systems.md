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

# 36. Testing Kafka systems

Correctness cannot be established by compiling a producer. A payment pipeline must be tested when an acknowledgement is lost, a consumer restarts after its side effect, or a transaction aborts. An inventory projection must be tested with replayed movements and tombstones, not just one happy-path record.

Use the narrowest test layer that can observe the behavior, then add integration or failure tests for the distributed boundaries. A topology test proves transformation logic; it does not prove broker replication or a database transaction.

**What you will learn**

- Which behaviors fit unit, topology, broker-integration, and system tests.
- How to use Kafka's mock client and Streams test utilities.
- How to test duplicates, rebalances, transactions, and recovery.

## Test pyramid and evidence boundaries

```mermaid
flowchart BT
  U[Unit: event validation and key policy]
  T[Topology: window, join, store]
  I[Broker integration: send, fetch, commit, transaction]
  S[System: broker loss, rebalance, rolling upgrade]
  U --> T --> I --> S
  U -. cannot prove .-> I
  T -. cannot prove .-> S
```

Use unit tests for business rules, serializers, and key selection. `MockProducer`, `MockConsumer`, and `MockAdminClient` help test client interactions without a broker, but mocks do not reproduce network behavior, coordinator state, or protocol negotiation. `TopologyTestDriver` is appropriate for deterministic Streams logic; it does not run a real broker.

## Topology test for inventory movement

The example feeds a retail inventory movement through a minimal topology and asserts its output. In a real projection, extend the test with negative movements, duplicates, zero stock, event-time windows, and store state.

```java
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Properties;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Produced;
import org.junit.jupiter.api.Test;

final class InventoryMovementTopologyTest {
    @Test
    void forwardsMovementWithItsWarehouseKey() {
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
            input.pipeInput("SKU-42|WH-1", 4L);
            var actual = output.readKeyValue();
            assertEquals("SKU-42|WH-1", actual.key);
            assertEquals(4L, actual.value);
        }
    }
}
```

This test checks a topology contract, not the semantics of a database upsert. Add a separate unit test for event deduplication and a broker integration test for group offsets and replay.

## Integration and failure tests

An integration test should use a real Kafka broker or a supported test cluster and exercise producer, consumer, Admin, serialization, and security paths. Use multiple brokers when the claim concerns ISR, leader election, or replica loss; a single broker cannot prove replication behavior. Kafka repository test fixtures are not necessarily published artifacts for application test dependencies, so check the supported client test utilities for the chosen build.

For payment and fraud, inject an ambiguous producer outcome, duplicate event ID, consumer crash before and after the ledger commit, transaction abort, and group rebalance. For inventory, replay the same movement, restart a stateful application during changelog restoration, and verify a compacted-topic tombstone.

```mermaid
sequenceDiagram
  participant Test as Integration test
  participant P as payment-api producer
  participant K as Multi-broker cluster
  participant F as fraud-scorer consumer
  participant DB as Idempotent ledger store
  Test->>P: Publish payment event
  P->>K: Produce with idempotence
  K--xP: Drop response after append
  P->>K: Retry batch
  K-->>P: Return duplicate-safe result
  F->>DB: Apply event by eventId
  Test->>Test: Restart consumer and assert one ledger effect
```

## Key terms in this chapter

| Term | Meaning | First deep treatment |
| --- | --- | --- |
| Mock client | A test implementation used to inspect client calls without a broker. | Chapter 36 |
| Topology test driver | An in-process Kafka Streams topology harness. | Chapter 18 |
| Integration test | A test using real Kafka components across an API boundary. | Chapter 36 |
| Failure injection | A deliberate failure used to verify recovery behavior. | Chapter 36 |

## Anti-patterns to watch out for

- Using a mock to claim replication or rebalance correctness. Use a multi-broker integration scenario.
- Asserting only output records. Also inspect state, offsets, and side-effect idempotency.
- Depending on wall-clock sleeps. Control timestamps or use bounded polling with explicit conditions.
- Treating one passing run as failure proof. Exercise repeated restart and crash points.

## Best practices

- Keep tests deterministic and close all clients and test drivers.
- Separate business invariant tests from broker protocol and operational tests.
- Test replay and duplicate delivery with stable business IDs.
- Preserve a reproducible cluster configuration for transaction and ISR tests.

## Design checklist

- [ ] Does each test claim use the layer capable of observing it?
- [ ] Are test records keyed and timestamped like production records?
- [ ] Are failures injected at ambiguous side-effect boundaries?
- [ ] Are all test resources closed and outputs deterministic?

## Summary

Kafka systems need layered evidence: unit tests for application rules, topology tests for stream logic, broker integration for client and coordinator behavior, and multi-node failure tests for replication and recovery. No one layer proves the entire pipeline.

## Where to go next

See [Streams testing](18-streams-dsl-processor-api-and-testing.md), [troubleshooting](37-troubleshooting-antipatterns-and-emergencies.md), and [design patterns](34-design-patterns-playbook.md).
