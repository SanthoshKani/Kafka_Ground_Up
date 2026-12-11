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

# 19. Streams operations, rebalances, and upgrades

During a retail flash sale, adding Streams instances can increase parallel work only when the input topics have enough partitions. Stateful tasks also need local state restoration, so a scaling event can temporarily increase load before it improves throughput. A fraud-scoring service has the same challenge during market open: scaling is a stateful assignment and recovery operation, not just a thread-count change.

**What you will learn**

- How Streams instances, threads, and tasks affect parallelism.
- How changelog restoration and standby replicas affect recovery time.
- How to operate internal topics, resets, upgrades, and application health.

## Scale with partitions and state in mind

`application.id` identifies a Streams application and determines its consumer group and internal topic namespace. Each process can run multiple stream threads, but effective task parallelism is bounded by the topology's source partitions and sub-topology structure. Adding instances beyond available tasks does not create useful parallelism.

The state directory holds local state. Changelog topics allow state restoration after local state is lost; standby replicas can reduce recovery time by maintaining copies of state on other instances. They consume broker resources and do not eliminate the need for changelog correctness or recovery testing. Internal topic replication factor and ACLs must be appropriate for the cluster.

```mermaid
flowchart LR
  T[Topic partitions] --> Tasks[Streams tasks]
  Tasks --> I1[Instance A threads]
  Tasks --> I2[Instance B threads]
  Tasks --> Ch[(Changelog topics)]
  Ch --> Restore[Restore local state after reassignment]
  Ch --> Standby[Standby task catches up]
```

## Rebalances and restoration

When instances join, leave, or fail, tasks may be reassigned. A stateful task can restore its store from changelog records before it is ready to process current input. A rebalance that moves many stateful tasks can therefore produce temporary processing lag even when brokers and producers are healthy.

Kafka Streams has its own assignment and group behavior that evolves across releases. Configuration and protocol support should be checked for the exact Kafka client and broker version. Do not assume that classic consumer-group terminology maps one-to-one to Streams task assignment; inspect the application state, active tasks, standby tasks, restoration progress, and input lag together.

## Application lifecycle and failure response

The application should observe state before it starts processing and close from an owner thread such as `main` or a shutdown hook. A StreamThread failure handler chooses whether to replace a thread, shut down one client, or shut down the application; it is not a general retry policy for invalid data or external side effects. An operator or process supervisor should react to terminal application state and restart only according to a recovery plan.

```java
import java.time.Duration;
import java.util.Properties;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler;

final class RetailStreamsService {
    private static final System.Logger LOGGER =
        System.getLogger(RetailStreamsService.class.getName());

    static void start(Topology topology, Properties properties) {
        KafkaStreams streams = new KafkaStreams(topology, properties);

        // Observe startup, restoration, and terminal state transitions.
        streams.setStateListener((newState, oldState) -> {
            LOGGER.log(System.Logger.Level.INFO,
                "Kafka Streams state changed from {0} to {1}", oldState, newState);
            if (newState == KafkaStreams.State.ERROR) {
                LOGGER.log(System.Logger.Level.ERROR,
                    "Streams entered ERROR; escalate to the service supervisor");
            }
        });

        // This conservative policy stops the client; it does not hide a failed task.
        streams.setUncaughtExceptionHandler(exception -> {
            LOGGER.log(System.Logger.Level.ERROR,
                "Stream thread failed; stopping this client", exception);
            return StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.SHUTDOWN_CLIENT;
        });

        // close() runs outside StreamThread so it can wait for the worker threads.
        Runtime.getRuntime().addShutdownHook(new Thread(
            () -> streams.close(Duration.ofSeconds(30)),
            "retail-streams-shutdown"));
        streams.start();
    }
}
```

`RetailStreamsService` is a lifecycle example, not a complete service container: the caller must keep the process alive, expose health, and decide how a stopped client is replaced. Do not call `close()` from a processor or StreamThread. A thread-replacement response is appropriate only when the failure is recoverable and the application can safely continue after task reassignment; malformed business data needs an explicit record-level policy.

```mermaid
stateDiagram-v2
  [*] --> CREATED
  CREATED --> REBALANCING
  REBALANCING --> RUNNING: assignment and restoration complete
  RUNNING --> REBALANCING: membership or topology task change
  RUNNING --> PENDING_SHUTDOWN: close requested
  REBALANCING --> PENDING_SHUTDOWN: close requested
  PENDING_SHUTDOWN --> NOT_RUNNING
  RUNNING --> ERROR: unrecoverable application failure
  ERROR --> [*]: supervisor decides recovery
```

```mermaid
sequenceDiagram
  participant S as Streams instance
  participant G as Group coordinator
  participant C as Changelog topic
  participant I as Local state store
  S->>G: Join application group
  G-->>S: Assign task and input partitions
  S->>C: Fetch state changelog from checkpoint
  C-->>I: Restore store records
  S->>S: Mark task ready and resume processing
```

## Reset, restart, and upgrade decisions

The application reset tool is for controlled resets of a Streams application's input offsets and, where selected, its internal topics. Stop the application first. A reset is not a generic way to “clear lag”; deleting or resetting internal state can change application results. Use a new `application.id` when intentionally building an independent projection or testing a replay in parallel.

Rolling upgrades require compatible binaries, broker protocols, and Streams state. Follow the documented upgrade path, preserve state directories where appropriate, and treat internal topic format changes as release-specific. Confirm that all application instances have upgraded before advancing any version or feature state that removes rollback compatibility.

Security settings for Streams are Kafka client settings. The application identity needs permissions to read source topics, write sink and internal topics, and join its application group. Monitor the app's state transitions, task assignment, record processing, restoration, and commit activity. Use `KafkaStreams.state()` and the application's metrics, but do not build a liveness probe that declares the service healthy solely because the process is alive.

## Key terms in this chapter

| Term | Meaning | First deep treatment |
| --- | --- | --- |
| Stream task | The unit of Streams work assigned to partitions in a sub-topology. | Chapter 17 |
| Changelog topic | A Kafka topic used to reconstruct state stores. | Chapter 17 |
| Standby task | A replica of state maintained to speed recovery. | Chapter 19 |
| Application reset | A controlled change to Streams offsets and selected internal state. | Chapter 19 |

## Anti-patterns to watch out for

- Scaling threads without enough input partitions. It adds idle threads but no task-level parallelism.
- Restarting stateful applications repeatedly during restoration. It prolongs recovery and increases load.
- Resetting offsets while instances are running. Stop the application and use a reviewed reset plan.
- Deleting internal topics to clear a problem. This can invalidate state and application identity.

## Best practices

- Track task restoration and business freshness as well as process health.
- Size partitions, internal topic replication, and standby capacity together.
- Use a separate application ID for a parallel rebuild or replay.
- Rehearse rolling upgrade and rollback with representative state size.

## Design checklist

- [ ] Does the partition count support the desired task parallelism?
- [ ] Is there a tested recovery time objective for state restoration?
- [ ] Are reset and internal-topic operations gated and reviewed?
- [ ] Are broker, client, and Streams upgrade versions compatible?

## Summary

Streams operations combine group assignment, local state, changelog restoration, and version compatibility. Scaling and recovery plans must account for task count and state size, not only process count or CPU utilization.

## Where to go next

See [Kafka Streams model](17-kafka-streams-model.md), [configuration model](24-configuration-model.md), and [operating and recovering clusters](27-operating-and-recovering-clusters.md).
