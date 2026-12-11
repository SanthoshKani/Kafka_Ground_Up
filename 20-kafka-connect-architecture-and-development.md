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

# 20. Kafka Connect: architecture and development

Kafka Connect is a framework for continuously moving data between Kafka and external systems. A **source** connector reads from an external system into Kafka; a **sink** connector reads from Kafka and writes to an external system. Connect manages plugin lifecycle, task execution, offsets, converters, transformations, and worker coordination.

Connect and Kafka Streams solve different problems. A JDBC source connector may capture order changes from a database; a Streams topology may join those events with product state and calculate recommendations. A Single Message Transform (SMT) edits or filters one record; it is not a multi-record join or aggregation engine.

**What you will learn**

- How a connector plans work and tasks execute it in Connect workers.
- How source and sink offsets relate to movement between Kafka and external systems.
- How converters, SMTs, and error handling fit into a connector pipeline.

```mermaid
flowchart LR
  SourceDB["Order database"] --> SourceConnector["SourceConnector<br/>plans tasks"]
  SourceConnector --> SourceTask["SourceTask<br/>polls + source offsets"]
  SourceTask --> ConvertIn["Converter / SMT"]
  ConvertIn -->|Kafka producer| Orders[("order-events topic")]
  Orders -->|Kafka consumer| ConvertOut["Converter / SMT"]
  ConvertOut --> SinkTask["SinkTask<br/>put / flush"]
  SinkTask --> Destination["Search or warehouse"]
  Worker["Connect worker<br/>plugin + lifecycle + REST"] -. manages .-> SourceConnector
  Worker -. manages .-> SinkTask
```

The worker coordinates plugins and Kafka clients; the connector/task code owns its external-system behavior. Source offsets and sink commit boundaries must match what has durably reached the relevant system.

## Connector, task, worker

```text
External order database
  -> SourceConnector plans shard tasks
  -> SourceTask polls records + source offsets
  -> Connect converter / SMT chain / producer
  -> Kafka topic: order-events
  -> Connect consumer / SMT / converter
  -> SinkTask writes to search or warehouse
  -> External destination
```

- A **connector** validates configuration and plans task configurations. It describes work; it should not be the long-running data loop.
- A **task** performs data movement. Source tasks poll external data; sink tasks receive batches from Kafka.
- A **worker** is the Connect process that loads plugins, starts tasks, manages clients and lifecycle, and exposes the REST management surface.
- In **standalone** mode, configuration and execution are local to a process. In **distributed** mode, workers coordinate and distribute connectors/tasks.

The public plugin contracts are separate from Connect runtime implementation classes. Package a connector against the supported Connect API for the target release; do not depend on private worker classes.

## Source connector: external database to Kafka

A source task emits `SourceRecord` values, including destination topic/partition information and a stable **source partition** plus **source offset**. For a database change stream, the source partition might identify a shard and the source offset might be a database log sequence plus tie-breaker. The connector must make those identities stable enough to resume correctly.

```java
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;

import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;

public final class OrderShardSourceTask extends SourceTask {
    private volatile boolean stopping;
    private OrderChangeReader reader;

    @Override
    public void start(Map<String, String> properties) {
        OrderChangeReaderFactory factory = ServiceLoader.load(OrderChangeReaderFactory.class)
            .findFirst()
            .orElseThrow(() -> new IllegalStateException("No order change reader factory is installed"));
        this.reader = factory.connect(properties);
    }

    @Override
    public List<SourceRecord> poll() throws InterruptedException {
        if (stopping) {
            return null;
        }
        return reader.readNextBatch();
    }

    @Override
    public void stop() {
        stopping = true;
        if (reader != null) {
            reader.wakeup();
        }
    }

    @Override
    public String version() {
        return "1.0.0";
    }

    public interface OrderChangeReader {
        List<SourceRecord> readNextBatch() throws InterruptedException;
        void wakeup();
    }

    public interface OrderChangeReaderFactory {
        OrderChangeReader connect(Map<String, String> properties);
    }
}
```

`OrderChangeReader` and its factory are application-specific adapters, not Kafka classes; the connector package registers a factory provider with Java's service loader. A real `poll()` should return control regularly when idle so the worker can honor pause/stop requests. `stop()` may be invoked from another thread and should unblock a waiting poll. Source offsets should represent the source's durable position, not a timestamp alone if timestamps can tie or arrive out of order.

Connect tracks records sent to Kafka and source offsets. It must not checkpoint a source position beyond records that have safely reached the Kafka boundary. The optional `commit` and `commitRecord` task hooks let a connector also persist progress in the external system; they are not required for Connect's own offset storage.

## Sink connector: Kafka to an external index

A sink task receives `SinkRecord` batches through `put`. If it buffers writes, `flush`/`preCommit` must ensure that offsets are committed only after the external write is durable. The Connect runtime uses the task's safe-to-commit offsets. Retriable failures are signaled with a `RetriableException`; non-retriable errors should not be disguised as success.

```java
import java.util.Collection;
import java.util.Map;
import java.util.ServiceLoader;

import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.sink.SinkTask;

public final class OrderSearchSinkTask extends SinkTask {
    private SearchIndex index;

    @Override
    public void start(Map<String, String> properties) {
        SearchIndexFactory factory = ServiceLoader.load(SearchIndexFactory.class)
            .findFirst()
            .orElseThrow(() -> new IllegalStateException("No search index factory is installed"));
        index = factory.connect(properties);
    }

    @Override
    public void put(Collection<SinkRecord> records) {
        for (SinkRecord record : records) {
            if (!(record.key() instanceof String orderId)) {
                throw new IllegalArgumentException("Expected orderId string key");
            }
            index.upsert(orderId, record.value());
        }
    }

    @Override
    public void stop() {
        // stop() can follow a partial or failed start(), and may be called more than once.
        SearchIndex current = index;
        index = null;
        if (current != null) {
            current.close();
        }
    }

    @Override
    public String version() {
        return "1.0.0";
    }

    public interface SearchIndex {
        void upsert(String orderId, Object value);
        void close();
    }

    public interface SearchIndexFactory {
        SearchIndex connect(Map<String, String> properties);
    }
}
```

This example assumes the index upsert is durable and idempotent by `orderId`; the application registers its factory through Java's service loader. If the destination cannot make writes durable before `put` returns, implement the appropriate flush/pre-commit behavior and return only offsets safe to commit. A sink write can succeed while the Connect offset commit fails, so the record can be delivered again; destination idempotency is still required. `stop()` first detaches the resource reference, then closes it if startup created it; a real connector should also make its task-stop signal visible to any poll or write loop.

## Converter versus serializer

Kafka client **serializers** convert application key/value types to bytes for producer records. A Connect **converter** maps between Connect's schema/value model and Kafka bytes. They are distinct extension boundaries. Converters such as JSON or Avro formats define how values are represented; the broker itself still stores bytes and does not enforce the external data schema.

A **schema** and **value** are paired in Connect records where the converter/connector uses schemaful data. Define compatibility, optional fields, nulls, and key semantics across source, topic, and sink. A converter change can alter the byte-level contract even when the visible business fields look similar.

## SMTs and error handling

An SMT runs per record in a configured chain. It may add, rename, or remove fields, route records, or filter by returning null. Use SMTs for simple record-local operations; use Streams or application code for joins, windows, aggregations, and business workflows.

Error tolerance and retries must be chosen deliberately. A filtered or tolerated record may not produce a broker acknowledgement, so source offset tracking must follow Connect's contract. A dead-letter topic is useful only if it preserves enough original context and the operational process can replay/fix those records. Do not configure broad tolerance simply to keep tasks running while hiding data loss.

## Operating Connect

Monitor connector/task status, worker health, source/sink throughput, retries, failed records, offset progress, and downstream latency. Plugin classloading/isolation belongs to the worker runtime; keep connector dependencies packaged and compatible. Distributed workers need consistent cluster configuration, internal topics, security, and plugin availability.

The REST API manages connector and task lifecycle; it is not the Kafka broker binary protocol. Treat create, pause, restart, and delete operations as control-plane actions. Use authentication and authorization on the REST listener as well as Kafka client security.

## Cross-cluster replication with MirrorMaker 2

MirrorMaker 2 is built on Kafka Connect and uses connector tasks to copy data between Kafka clusters. Its principal flows include:

- A source connector copies selected topic records and can synchronize topic configurations and ACLs when enabled.
- A checkpoint connector emits translated consumer-group offset checkpoints.
- A heartbeat connector emits records that help observe replication flows and end-to-end connectivity.

Intra-cluster replication copies partition replicas within one cluster; MirrorMaker 2 copies records across clusters. A checkpoint is a translated position, not a direct copy of the source cluster's group metadata. Applying translated offsets to a target group is a separate, controlled operation. Validate topic selection, naming, ACL policy, identity mapping, offset translation, loop prevention, and failover procedure before treating the target as a recovery environment.

Retail may use a primary-to-disaster-recovery flow or aggregate events from regional clusters. Active-active flows require explicit conflict/ownership rules; replicating events does not resolve concurrent writes to the same business entity.

## Connect design checklist

- Is the plugin a source or sink, and who owns task division?
- Are source partition/offset identities stable across task movement and restart?
- Can the source repeat records without losing data?
- Does the sink make writes idempotent or track safe flush/pre-commit boundaries?
- Are converter schemas and key bytes compatible with existing consumers?
- Are SMTs record-local and deterministic?
- Are retries, tolerance, dead-letter, and manual replay policies explicit?
- Are plugins and required dependencies installed consistently across workers?

```mermaid
sequenceDiagram
  participant S as order database
  participant ST as Source task
  participant K as order-events
  participant KT as Sink task
  participant D as Search projection
  S->>ST: Read changed order
  ST->>K: Produce record and source offset
  K-->>KT: Consume record from sink group
  KT->>D: Apply idempotent write
  KT-->>KT: Flush and record sink progress
```

## Key terms in this chapter

| Term | Meaning | First deep treatment |
| --- | --- | --- |
| Connector | Plugin that defines external system configuration and creates tasks. | Chapter 20 |
| Task | Unit of source or sink work executed by a worker. | Chapter 20 |
| Converter | Maps Kafka Connect data to/from serialized bytes. | Chapter 20 |
| SMT | Single Message Transform that changes an individual record. | Chapter 20 |
| Source offset | Connector progress token used to resume reading the external system. | Chapter 20 |

## Anti-patterns to watch out for

- Putting all concurrency in the connector while ignoring task parallelism and source partitioning. Match task count to real independent work.
- Assuming a sink write and Kafka offset are one atomic transaction. Use destination idempotency or a connector-specific exactly-once capability where supported.
- Using an SMT for multi-record joins or aggregation. Use Streams or a dedicated processor for stateful cross-record logic.

## Best practices

- Make source offsets resume safely and sink writes idempotent.
- Test connector behavior on task restart, rebalance, partial batch failure, and destination outage.
- Keep plugin versions and dependencies consistent across every worker.

## Design checklist

- [ ] Is the external source's change cursor monotonic and resumable?
- [ ] Does task parallelism respect source/destination limits?
- [ ] Are converter schema settings consistent across producers and consumers?
- [ ] Are retry, DLQ, and data-loss policies explicit?

## Summary

Connect standardizes plugin lifecycle and worker coordination for moving records between Kafka and external systems. Correctness still depends on source-offset semantics, sink durability, serialization, and explicit handling of partial failures.

## Where to go next

Next, [Admin API and cluster operations](22-admin-api-and-cluster-operations.md) covers the API used to provision and inspect the Kafka resources these applications need.
