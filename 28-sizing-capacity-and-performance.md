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

# 28. Sizing, capacity, and performance

Capacity planning begins with the workload, not a guessed broker count. A fraud pipeline may have a short decision-time objective and burst at market open. A retail system may experience a sharp, predictable peak during a flash sale. Both require enough headroom for replication, retention, recovery, and consumer work—not only average producer throughput.

**What you will learn**

- How to estimate bytes, storage, and partition parallelism.
- How replication and retention change the capacity equation.
- How to benchmark and tune one measured bottleneck at a time.

## Describe workload shape

Record sustained and peak records per second, average and tail serialized size, key distribution, consumer fan-out, retention period, replication factor, and compression. Include protocol overhead and indexes in storage estimates. Estimate the bytes written per broker and the bytes transferred to each consumer group; every independent group reads the stream again.

A planning estimate for uncompressed logical data is:

`daily bytes ≈ events/second × average serialized bytes × 86,400`

For a rough replicated storage estimate:

`replicated bytes ≈ daily bytes × retained days × replication factor`

These are planning estimates, not Kafka guarantees. Compression ratio, segment/index overhead, concurrent cleanup, tiered storage, and workload skew change the actual result.

```mermaid
flowchart LR
  W[Rate and payload size] --> D[Daily bytes]
  D --> R[Retention window]
  R --> F[Replication factor]
  F --> S[Broker storage and network budget]
  K[Key skew] --> P[Partition and consumer parallelism]
  P --> L[Latency and recovery test]
```

## Partitions, replication, and recovery headroom

Partitions allow parallelism and spread leadership, but every partition adds metadata, log/index files, recovery work, and controller work. A consumer group cannot run more active partition tasks than its assigned partitions. A single hot key remains ordered in one partition and can become a throughput bottleneck.

Replication multiplies disk writes and network traffic. Under-replicated partitions and recovery from broker failure consume capacity that normal steady-state throughput estimates often omit. Size for the expected maintenance and failure case, not only the no-failure average.

For finance, establish a peak fraud decision objective and measure end-to-end record age under a broker restart and downstream slowdown. For retail, replay the expected flash-sale rate while measuring `inventory-movements` ingestion, projection writes, and storefront freshness.

## Calculate a first-pass estimate in Java

This small calculator makes assumptions visible. It estimates raw data volume only; it is not a storage sizing tool and does not model compression, indexes, tiered storage, or uneven partition distribution.

```java
import java.time.Duration;

record Workload(long eventsPerSecond, long averageRecordBytes,
                int retentionDays, int replicationFactor) {}

final class CapacityEstimate {
    private static final long SECONDS_PER_DAY = Duration.ofDays(1).toSeconds();

    static long replicatedBytesPerRetentionWindow(Workload workload) {
        if (workload.eventsPerSecond() < 0 || workload.averageRecordBytes() < 0
                || workload.retentionDays() < 0 || workload.replicationFactor() < 1) {
            throw new IllegalArgumentException("Invalid workload estimate inputs");
        }
        return Math.multiplyExact(
            Math.multiplyExact(
                Math.multiplyExact(workload.eventsPerSecond(), workload.averageRecordBytes()),
                Math.multiplyExact(SECONDS_PER_DAY, workload.retentionDays())),
            workload.replicationFactor());
    }

    public static void main(String[] args) {
        Workload payments = new Workload(20_000, 900, 14, 3);
        System.out.println(replicatedBytesPerRetentionWindow(payments));
    }
}
```

The sample uses payment traffic as an input scenario, not as a recommended production rate. Round storage upward with tested headroom and account for replication traffic, disk replacement, broker recovery, and retention overlap. For money values in actual events, keep integer minor units; do not use floating-point amounts.

## Measure and tune

Use the producer and consumer performance tools only in a controlled environment with representative record sizes, keys, compression, and consumers. Establish throughput and tail-latency baselines before changing configs. Producer batching (`batch.size`, `linger.ms`), compression, consumer fetch settings, broker network/request threads, storage, page cache, and downstream processing can all affect different parts of the path.

Keep JVM heap large enough for Kafka's runtime but preserve memory for the operating system page cache. Kafka's sequential log I/O benefits from page cache; setting an unnecessarily large heap can reduce file-system cache. Disk latency, network bandwidth, and CPU for compression are workload-specific and should be measured.

```mermaid
sequenceDiagram
  participant B as Baseline test
  participant M as Metrics and profile
  participant H as Hypothesis
  participant C as One config change
  participant V as Verification
  B->>M: Record throughput, p99 latency, CPU, disk, errors
  M->>H: Identify measured bottleneck
  H->>C: Change one related parameter
  C->>V: Repeat same workload and failure condition
  V-->>B: Keep only if objective improves without regression
```

## Key terms in this chapter

| Term | Meaning | First deep treatment |
| --- | --- | --- |
| Throughput | Records or bytes processed per unit time. | Chapter 28 |
| Tail latency | Latency near a high percentile rather than an average. | Chapter 28 |
| Headroom | Capacity reserved for bursts, recovery, or maintenance. | Chapter 28 |
| Key skew | Uneven distribution of records across key partitions. | Chapter 28 |

## Anti-patterns to watch out for

- Sizing from average message rate only. Include peaks, retention, replication, fan-out, and recovery.
- Adding partitions to fix any lag. First check key skew and downstream processing capacity.
- Tuning without a baseline. Change one hypothesis-driven setting and repeat the same test.
- Allocating all memory to heap. Preserve memory for the operating system's file cache.

## Best practices

- Measure realistic record sizes and key distributions.
- Include replication and failure recovery in throughput and disk budgets.
- Set a latency budget for producer, broker, consumer, and external side effects.
- Re-test after release, hardware, schema, or workload changes.

## Design checklist

- [ ] Are peak and sustained rates separately measured?
- [ ] Does the estimate include retention, replication, and consumer fan-out?
- [ ] Is per-key skew represented in the benchmark?
- [ ] Does the test include a broker or downstream failure?

## Summary

Kafka sizing is a workload and recovery exercise. Model bytes, retention, replication, and skew, then benchmark representative traffic and tune only the measured bottleneck while protecting end-to-end latency and recovery objectives.

## Where to go next

See [monitoring and alerting](30-monitoring-metrics-and-alerting.md), [deployment](29-deployment-kubernetes-and-multi-datacenter.md), and [financial systems](32-financial-systems-by-design.md).
