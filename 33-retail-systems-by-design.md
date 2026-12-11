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

# 33. Retail systems by design

Retail systems often have several useful event streams at once: orders, stock movements, price updates, clicks, searches, and shipments. Kafka lets checkout, fulfillment, inventory, pricing, and recommendation services consume those facts independently. The design challenge is choosing the right key and state boundary for each workflow.

**What you will learn**

- How order, inventory, pricing, routing, shipment, and recommendation flows use distinct topics and keys.
- Why stock reservation is a business invariant rather than a broker append.
- How replayable events support projections without confusing facts and current state.

## Start with the entities and invariants

| Domain fact | Example key | Why this key may fit |
| --- | --- | --- |
| Order lifecycle | `orderId` | Keep accepted, paid, routed, and shipped events for one order together. |
| Stock position | `sku|warehouseId` | Keep stock changes for one physical inventory position together. |
| Current price | `sku` | Represent the latest price for each SKU as a keyed changelog. |
| Customer activity | `customerId` | Group purchases/interactions for a customer profile or feature view. |
| Recommendation result | `customerId` | Keep the latest recommendation set for a customer together. |

These are not interchangeable. An order topic keyed by `orderId` does not automatically preserve per-SKU inventory order. An order with several SKUs must be decomposed into item-level reservation events or sent through a service that coordinates stock for each SKU/store key.

## Topic and event catalog

Separate the immutable business timeline from a materialized current-state view. Example contracts:

| Topic | Key | Record meaning | Typical consumer |
| --- | --- | --- | --- |
| `order-events` | `orderId` | `OrderPlaced`, `OrderCancelled`, `OrderShipped` facts | Order lifecycle, analytics |
| `inventory-movements` | `sku|warehouseId` | Stock receipt, reservation, release, sale, or adjustment fact | Inventory projection, audit |
| `inventory-levels` | `sku|warehouseId` | Latest absolute stock view or tombstone | Pricing and read-only inventory views |
| `price-updates` | `sku` | Price change with currency and effective time | Checkout and storefront |
| `customer-activity` | `customerId` | Browsing, cart, and purchase signals | Recommendation processor |
| `product-recommendations` | `customerId` | Versioned model output for a customer/context | Storefront |
| `order-routing-decisions` | `orderId` | Warehouse or carrier selected for an order | Fulfillment service |
| `shipment-events` | `orderId` | Shipment lifecycle facts | Storefront, support, analytics |

Example immutable order and item-level reservation request:

```json
{
  "eventId": "evt-order-551",
  "schemaVersion": 1,
  "eventType": "OrderPlaced",
  "orderId": "order-551",
  "customerId": "customer-18",
  "currency": "USD",
  "items": [
    {"warehouseId": "warehouse-12", "sku": "sku-84", "quantity": 2, "unitPriceMinor": 1299}
  ]
}
```

The order is keyed by `orderId`; the reservation work must be keyed by the inventory position, encoded as `sku|warehouseId`. An order with several lines fans out into several reservation requests. Include a stable `reservationId` in the application request so retries of one line's reservation remain identifiable. Keep the currency and minor-unit amount in the event; the broker does not enforce money arithmetic or pricing rules.

## End-to-end flow

```mermaid
flowchart LR
  WEB["Storefront"] -->|OrderPlaced| O[("order-events")]
  O --> ROUTE["Order router"]
  ROUTE -->|Warehouse/carrier decision| F[("order-routing-decisions")]
  STOCK["Inventory source"] -->|StockChanged| I[("inventory-movements")]
  I --> MAT["Inventory projection"]
  MAT -->|Current state| IC[("inventory-levels")]
  IC --> PR
  PR["Pricing / promotion Streams app"] -->|Price changes by SKU| PRICE[("price-updates")]
  WEB -->|Click/search events| ACT[("customer-activity")]
  ACT --> ENG["Recommendation processor"]
  ENG -->|Recommendations| REC[("product-recommendations")]
  F --> SHIP["Shipment service"]
  SHIP -->|Shipment lifecycle| SE[("shipment-events")]
```

An event can feed several independent consumer groups. Order routing may need low-latency decisions, while analytics and recommendation model training may prefer longer replay windows. Separate topics, access controls, retention, and schema ownership where the needs differ.

## Reservation is a business decision, not a Kafka append

The current inventory view can be stale by the time two checkouts act on the same SKU. The system that owns stock must enforce the reservation invariant with an atomic conditional update or equivalent concurrency control. Kafka partitions serialize messages for a key, but they do not prevent writes from a second service, an offline store system, or a database transaction that bypasses the topic.

```mermaid
sequenceDiagram
  participant Checkout as Checkout service
  participant Orders as order-events
  participant Router as Order coordinator
  participant Inventory as Inventory authority
  participant DB as Inventory database
  participant Movements as inventory-movements
  Checkout->>Orders: Publish OrderPlaced(orderId)
  Orders->>Router: Consume order fact
  Router->>Inventory: Request one reservation per sku|warehouseId
  Inventory->>DB: Conditional reserve if available >= quantity
  DB-->>Inventory: Reserved or insufficient stock
  Inventory->>Movements: Publish InventoryReserved after durable reservation
  Inventory-->>Router: Return accepted/rejected result
  Router->>Orders: Publish OrderConfirmed or OrderRejected
```

The sequence is an application design pattern. A process crash after the database reservation but before publishing `InventoryReserved` must be handled through an outbox or a retryable database state machine; the event may be published again. Never publish `OrderConfirmed` before the authoritative inventory reservation has succeeded.

## Order routing

The order service publishes `OrderPlaced` keyed by `orderId`. A consumer group distributes partitions to routing workers. Processing should be idempotent: if a worker completes an external fulfillment request and crashes before its Kafka offset commit, the record can be replayed. Use an order ID or stable command ID as the external idempotency key and make state transitions explicit.

Avoid committing before the warehouse/shipping system confirms durable acceptance. Conversely, if the external request times out, the outcome may be unknown; query by idempotency key or reconcile before issuing a new command. Kafka does not infer the result from a failed HTTP response.

## Inventory updates and reservation boundaries

Inventory change events in `inventory-movements` should describe the source of truth (receipt, reservation, release, shipment, adjustment) and identify the stock position with the `sku|warehouseId` key. The compacted `inventory-levels` topic can represent current quantity; the movement topic preserves the full timeline. Keep those responsibilities separate if audit and current-state lookup have different retention needs.

Kafka's partition order serializes only events for one partition. A conditional stock decrement, reservation expiry, and concurrent checkout policy belong in the inventory authority. A consumer's current projection may lag; if checkout uses it, define acceptable staleness and a safe reservation protocol. Do not assume a `KTable` or compacted topic is a lock.

## Dynamic pricing with Streams

A pricing application can read current stock state and publish `price-updates`. For a join, the records must have matching keys and compatible partitioning. If an order stream is keyed by `orderId` and inventory is keyed by `sku|warehouseId`, the application must deliberately explode/rekey order items or build a suitable lookup path; a join does not magically match unrelated keys. The example below reads inventory state alone to show how the composite input key becomes the canonical SKU output key.

Illustrative Streams shape for reading current levels and publishing a SKU-keyed price update:

```java
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Produced;

public final class RetailPriceProjection {
    public static Topology build() {
        StreamsBuilder builder = new StreamsBuilder();
        KTable<String, String> inventory = builder.table(
            "inventory-levels",
            Consumed.with(Serdes.String(), Serdes.String()));

        inventory.toStream()
            .filter((inventoryKey, level) -> level != null)
            .selectKey((inventoryKey, level) -> skuFromInventoryKey(inventoryKey))
            .mapValues((sku, level) -> priceUpdateFor(level))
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

    private static String priceUpdateFor(String inventoryLevel) {
        if (!inventoryLevel.startsWith("onHand=")) {
            throw new IllegalArgumentException("Expected absolute onHand inventory level");
        }
        long onHand = Long.parseLong(inventoryLevel.substring("onHand=".length()));
        long priceMinor = onHand <= 5 ? 1_199L : 1_299L;
        return "priceMinor=" + priceMinor + ";currency=USD";
    }
}
```

This is an illustrative two-tier policy, not production pricing advice. It drops inventory tombstones, assumes one selected warehouse per SKU, and requires an explicit aggregation or selection rule when several warehouses serve a SKU. The output key is `sku` even though the input key is `sku|warehouseId`. A dynamic price decision must define the authoritative price service, currency/rounding rules, promotion precedence, effective time, and stale-data behavior.

If the pricing topology later joins sales events to inventory state, rekey the sales input to `sku|warehouseId` and ensure compatible key serialization and partitioning. The pricing app should emit a derived price, not silently rewrite the authoritative catalog price. An output should carry the input IDs, model/rule version, effective time, and an explanation code so a later audit can reproduce why the price changed.

### Java producer: publish a stock movement

The example publishes a durable stock movement to the immutable event topic. The composite key format below assumes warehouse IDs and SKUs cannot contain `|`; a production contract should define one canonical, collision-free encoding and keep it stable across client languages.

```java
import java.nio.charset.StandardCharsets;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

public class PublishStockMovement {
    public static void main(String[] args) throws Exception {
        Properties properties = new Properties();
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "broker-1:9092,broker-2:9092");
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.put(ProducerConfig.ACKS_CONFIG, "all");
        properties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);

        String warehouseId = "warehouse-12";
        String sku = "sku-84";
        String inventoryKey = sku + "|" + warehouseId;
        String eventId = "evt-stock-8001";
        // Simplified value for the example; production events should use a versioned schema.
        String stockChanged = "eventId=" + eventId + ";type=StockReceived;quantityDelta=12";

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(properties)) {
            ProducerRecord<String, String> record =
                new ProducerRecord<>("inventory-movements", inventoryKey, stockChanged);
            record.headers().add("event-id", eventId.getBytes(StandardCharsets.UTF_8));

            // Wait for this example's broker result; use asynchronous sends for normal high-throughput paths.
            producer.send(record).get(30, TimeUnit.SECONDS);
        }
    }
}
```

The movement is a fact with a stable event ID; it does not overwrite the current stock value. Build `inventory-levels` from these facts or from the authoritative inventory service. Keep a reservation request separate from the confirmed `InventoryReserved` movement so a request is not mistaken for a completed stock change.

Producer idempotence protects retries managed by the producer protocol; it does not deduplicate a second business-level submission after an application restart. Preserve the same event ID for a retry of the same stock movement and make projection writes idempotent.

### Java consumer: idempotent inventory projection

An analytics or search projection can consume inventory events and update an external store. The following processing fragment runs inside the poll loop of a `KafkaConsumer<String, String>` configured with `enable.auto.commit=false`; `InventoryProjection.applyOnce` must atomically record the event ID and apply the projection update in that destination. If its database transaction commits but the Kafka offset commit fails, replay is expected and the duplicate event ID must not apply the delta twice. Treat invalid records through an explicit quarantine or stop/retry policy rather than committing past them.

```java
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Duration;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.header.Header;

public final class InventoryProjectionConsumer {
    public static void processBatch(
            KafkaConsumer<String, String> consumer,
            InventoryProjection inventoryProjection) throws SQLException {
        ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
        for (ConsumerRecord<String, String> record : records) {
            String eventId = eventIdFrom(record);
            inventoryProjection.applyOnce(
                eventId,
                record.key(),    // Canonical sku|warehouseId inventory position.
                record.value()); // Immutable movement; validate its type and quantity.
        }

        if (!records.isEmpty()) {
            // Commit the next offsets only after every projection write in this poll succeeds.
            consumer.commitSync(records.nextOffsets());
        }
    }

    private static String eventIdFrom(ConsumerRecord<String, String> record) {
        Header header = record.headers().lastHeader("event-id");
        if (header == null) {
            throw new IllegalArgumentException("Inventory movement is missing event-id header");
        }
        return new String(header.value(), StandardCharsets.UTF_8);
    }

    @FunctionalInterface
    public interface InventoryProjection {
        void applyOnce(String eventId, String inventoryKey, String movement) throws SQLException;
    }
}
```

This is at-least-once Kafka consumption with idempotent destination writes. Do not use this analytics projection as the lock for checkout. Use a separate authoritative reservation command flow, and reconcile projection totals against the inventory source when events are replayed or corrected.

## Recommendations and personalization

Click, search, cart, and purchase events belong in `customer-activity` and can feed feature aggregates and recommendation models. `product-recommendations` carries versioned output keyed by `customerId`. Partition by customer when customer-local aggregation is important, but consider hot customers and privacy boundaries.

Recommendations are often probabilistic and may be stale; they should not become an implicit source of truth for inventory, price, or payment authorization. Use explicit versioned model outputs, event-time windows, and a fallback path when `product-recommendations` is unavailable.

## Schema and replay planning

Retail consumers may replay months of order data after rebuilding a warehouse or recommendation projection. Deploy consumers that understand historical event versions before producers begin writing a new incompatible shape. Keep key encoding stable if partition-local ordering matters. Document null/tombstone behavior for current-state topics, and check whether compaction has removed history required for a replay.

## Retail anti-patterns

- One topic with mixed order, stock, click, and payment contracts.
- Keying all events by customer when stock reservation must serialize by `sku|warehouseId`.
- Treating partition count as a transparent scale knob.
- Assuming a committed offset proves an external shipment or payment happened.
- Using a stale inventory projection as an atomic stock reservation.
- Using compaction where a complete historical audit is required.
- Adding a Streams join without checking key Serdes and co-partitioning.
- Replaying into a non-idempotent destination without a duplicate/recovery plan.

## Key terms in this chapter

| Term | Meaning | First deep treatment |
| --- | --- | --- |
| Inventory movement | A fact describing receipt, reservation, release, or sale of stock. | Chapter 33 |
| Inventory level | Current keyed stock state, commonly represented as a compacted projection. | Chapter 33 |
| Reservation | Business decision that allocates stock to an order under concurrency rules. | Chapter 33 |
| Dynamic pricing | Price updates computed from current demand, inventory, and business rules. | Chapter 33 |

## Anti-patterns to watch out for

- Treating `orderId` as the right key for all inventory records. Stock order is per `sku|warehouseId`, so route inventory decisions by that entity.
- Decrementing stock from an order event without an atomic reservation rule. Use an inventory service or another concurrency-safe authority.
- Rebuilding recommendations from unbounded customer history in one consumer. Use retention, compacted projections, and stateful processing appropriate to the product need.

## Best practices

- Keep order lifecycle, stock movement, current inventory, price, shipment, and recommendation contracts separate.
- Make projections idempotent and preserve the source event ID for replay and reconciliation.
- Use Streams for keyed joins and aggregation; use Connect for managed movement to external systems.
- Document stale-state windows for storefront inventory and pricing.

## Design checklist

- [ ] Does each topic key match its entity and required ordering?
- [ ] Is inventory reservation authoritative under concurrent orders?
- [ ] Can derived inventory and recommendation state be rebuilt or reconciled?
- [ ] Are late events, duplicate events, and price-effective times handled?

## Summary

Retail systems benefit from separate event streams for orders, inventory, pricing, routing, shipment, and customer activity. Kafka provides durable distribution and replay; business services must own reservation, freshness, and idempotent projection rules.

## Where to go next

For source/sink integration and managed offsets, see [Kafka Connect](20-kafka-connect-architecture-and-development.md). For group assignment and progress semantics, see [consumers and groups](08-consumers-groups-offsets-and-rebalances.md).
