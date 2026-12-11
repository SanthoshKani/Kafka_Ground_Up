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

# 17. Kafka Streams: the model

Kafka Streams is a Java library for building stream-processing applications on Kafka. The application defines a topology; the library runs it using Kafka clients, partitions, local state stores, and internal topics. Streams is not a broker plug-in and does not move data to arbitrary systems in the way Connect does.

**What you will learn**

- How Streams applications turn topics into a distributed processing topology.
- How `KStream`, `KTable`, keys, state stores, tasks, and internal topics fit together.
- Where local state and Kafka changelogs support recovery for retail pricing and inventory.

## Event stream and changelog table

The distinction between `KStream` and `KTable` is foundational:

- A `KStream<K,V>` represents a sequence of independent events. Two records with the same key are still two events.
- A `KTable<K,V>` represents the latest value for each key from a changelog. A later value updates that key; a tombstone removes it.
- A `GlobalKTable<K,V>` is a replicated lookup view available to each application instance.
- A windowed table identifies a key and a time window; aggregation updates its result as input arrives.

For retail, `order-events` is a stream of order facts, while `price-updates` or `inventory-levels` can be read as tables of current keyed state. A stream-table join enriches each incoming event with the table value available when it is processed; a later table update does not automatically re-emit older stream events.

## Build a simple price update

This illustrative topology reads absolute stock levels keyed by `sku|warehouseId` and publishes a simple price update keyed by SKU. The example uses one warehouse per SKU to keep the transformation clear; a real pricing policy must define how stock across warehouses is combined. The delimited strings keep focus on topology shape; real systems should use an explicit typed schema and Serdes.

```java
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Produced;

public final class RetailPriceTopology {
    public static Topology build() {
        StreamsBuilder builder = new StreamsBuilder();
        KTable<String, String> inventoryLevels = builder.table(
            "inventory-levels",
            Consumed.with(Serdes.String(), Serdes.String()));

        inventoryLevels.toStream()
            .filter((inventoryKey, level) -> level != null)
            .selectKey((inventoryKey, level) -> skuFromInventoryKey(inventoryKey))
            .mapValues((sku, level) -> priceFor(level))
            .to("price-updates", Produced.with(Serdes.String(), Serdes.String()));
        return builder.build();
    }

    private static String skuFromInventoryKey(String inventoryKey) {
        int separator = inventoryKey.indexOf('|');
        if (separator <= 0 || separator == inventoryKey.length() - 1) {
            throw new IllegalArgumentException("Expected sku|warehouseId inventory key");
        }
        return inventoryKey.substring(0, separator);
    }

    private static String priceFor(String inventoryLevel) {
        if (!inventoryLevel.startsWith("onHand=")) {
            throw new IllegalArgumentException("Expected absolute onHand inventory level");
        }
        long onHand = Long.parseLong(inventoryLevel.substring("onHand=".length()));
        long priceMinor = onHand <= 5 ? 1_199L : 1_299L;
        return "priceMinor=" + priceMinor + ";currency=USD";
    }
}
```

The example assumes `inventory-levels` contains an absolute quantity encoded as `onHand=<integer>` and one selected warehouse per SKU. It drops inventory tombstones in this simple flow, maps the compacted table's composite key to the SKU key required by `price-updates`, and applies a deliberately small demonstration rule. The two topics intentionally have different key contracts. A production topology must define what inventory deletion means, validate input values, aggregate or select inventory across warehouses explicitly, and publish versioned price records with effective time and currency.

## Topologies, tasks, and state

`StreamsBuilder` constructs a deterministic graph of source topics, transformations, processors, state stores, and sinks. The topology must be built consistently by all instances using the same `application.id`. A topology's parallel work is split into **tasks** associated with input partitions/sub-topologies. `StreamThread` runs tasks; application instances distribute tasks through Kafka group coordination.

```mermaid
flowchart LR
  I["inventory-levels"] --> SRC["Source node"]
  SRC --> MAP["Map sku|warehouseId to sku"]
  MAP --> POLICY["Pricing policy"]
  POLICY --> OUT[("price-updates")]
  POLICY <--> STORE["Optional local state store"]
  STORE -. "changelog for recovery" .-> CT["Internal changelog topic"]
```

State stores are local to the application process but can be backed by changelog topics for restoration. If a task moves after rebalance or failure, the new owner restores the store from its changelog and resumes from Kafka offsets. This makes local state part of a distributed recovery design rather than a disposable cache.

Key-based operations such as grouping and joins require correct partitioning. If a transformation changes keys, Streams may need an internal repartition topic before the next key-based operation. A custom partitioner or inconsistent input data can violate the expected co-partitioning.

## Time, windows, and joins

Stream processing may use event time, processing time, or wall-clock time depending on the operation and timestamp extractor. A window defines which records belong in an aggregation/join interval; grace defines how long late records can still update a window. Event timestamps are not the same as offsets or broker append times.

Common operations include:

- **Tumbling window:** fixed, adjacent intervals.
- **Hopping window:** fixed-size windows that advance by a smaller step and overlap.
- **Session window:** activity groups separated by an inactivity gap.
- **Stream-stream join:** correlate two event streams within a time interval.
- **Stream-table join:** enrich an event with current keyed table state.
- **Aggregation:** update a keyed/windowed result from input events.

For fraud, a window might count failed payment attempts by account/device over a time horizon. Define late-event policy, event-time source, key, and state retention before implementing it.

## Run and configure

At minimum, a Streams application needs `application.id` and `bootstrap.servers`; source/sink Serdes and state configuration must match the topology. `application.id` is also used for group identity and prefixes internal topics. Configure unique writable `state.dir` locations when multiple local instances share a filesystem.

```java
Properties properties = new Properties();
properties.put(StreamsConfig.APPLICATION_ID_CONFIG, "retail-pricing-v1");
properties.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "broker-a:9092,broker-b:9092");
properties.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
properties.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
properties.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.AT_LEAST_ONCE);

KafkaStreams streams = new KafkaStreams(builder.build(), properties);
streams.setStateListener((newState, oldState) ->
    System.out.printf("Streams state changed: %s -> %s%n", oldState, newState));
Runtime.getRuntime().addShutdownHook(new Thread(() -> streams.close(Duration.ofSeconds(30))));
streams.start();
```

Register listeners before `start()`. `start()` launches background work; it does not mean all partitions are assigned and state is restored. Observe state, task errors, rebalances, and restoration. Close in a controlled lifecycle; do not call a blocking close from a stream-processing thread.

For Kafka-to-Kafka exactly-once processing, select the supported exactly-once processing guarantee and ensure broker/transaction settings satisfy that release's requirements. Streams integrates producer transactions and consumer offsets; it cannot transactionally include an arbitrary external database write. Do not override settings that Streams manages to implement its guarantee.

## Interactive queries and local state

Interactive queries expose local store state for application use. The application must know which instance owns the relevant key range, expose routing/metadata for remote instances as needed, and account for consistency during restoration and rebalances. A local store query is not automatically a cluster-wide query or an atomic snapshot of all partitions.

## Testing

Use the topology test driver for deterministic processor/topology behavior without a broker. Use integration tests for serialization, broker interaction, rebalances, transactions, state restoration, and internal topics. A unit test of a filter does not prove a distributed topology restores state correctly.

## Streams design checks

- Is each input a fact stream or a keyed state changelog?
- Are keys and Serdes consistent through group, join, and repartition steps?
- Are timestamp, window, lateness, and state-retention policies explicit?
- Are internal topics provisioned with appropriate replication and cleanup settings?
- Is the topology deterministic across all application instances?
- Can state be restored after task migration within the recovery objective?
- Does the guarantee cover only Kafka outputs, or are external side effects involved?

```mermaid
sequenceDiagram
  participant T as price-updates topic
  participant Task as Streams task
  participant Store as Local state store
  participant Changelog as Changelog topic
  participant Out as product-recommendations
  T->>Task: Records for assigned input partitions
  Task->>Store: Update keyed pricing state
  Task->>Changelog: Persist state changes for recovery
  Task->>Out: Emit recommendation event
  Note over Task,Store: Task placement follows input partitions and key locality
```

## Key terms in this chapter

| Term | Meaning | First deep treatment |
| --- | --- | --- |
| Topology | Graph of source, processing, state, and sink nodes. | Chapter 17 |
| `KStream` | Sequence of independent keyed records. | Chapter 17 |
| `KTable` | Changelog-backed view of latest value per key. | Chapter 17 |
| Task | Runtime unit processing assigned input partitions. | Chapter 17 |
| State store | Local keyed state maintained by a Streams task. | Chapter 17 |

## Anti-patterns to watch out for

- Treating `KTable` as a table that re-emits every old value. It models updates to latest keyed state.
- Performing blocking network or database work inside a processor. It stalls task progress; keep external effects behind a durable boundary.
- Changing key semantics without planning repartitioning. State locality and result correctness depend on consistent keys.

## Best practices

- Choose topic keys and serdes deliberately before building joins and aggregations.
- Give important stores stable names and plan internal-topic retention and replication.
- Use processing guarantees only with an explicit understanding of their Kafka-side scope.

## Design checklist

- [ ] Do all join and aggregation inputs use compatible key types and partitioning?
- [ ] Are state stores recoverable from their changelog topics?
- [ ] Are event-time, window, and late-record semantics specified?
- [ ] Are external side effects separately idempotent?

## Summary

Kafka Streams runs an application-defined topology across tasks aligned with Kafka partitions. Streams and tables represent different data semantics, while local state and changelogs support stateful processing and recovery.

## Where to go next

For managed movement between Kafka and external databases/search systems, see [Kafka Connect](20-kafka-connect-architecture-and-development.md).
