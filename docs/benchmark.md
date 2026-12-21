# Stream Processing Benchmarks

## Test Environment

The benchmarks were performed locally using Docker Desktop.

### Streaming Infrastructure

- Apache Kafka with 3 partitions
- Apache Flink 2.1.1
- 2 Flink TaskManagers
- 3 task slots per TaskManager
- Conversion stream parallelism: 3
- Flink checkpoint interval: 10 seconds
- ClickHouse analytical storage
- Python event simulator using confluent-kafka

The benchmark focuses on the stateful conversion pipeline:

```text
Kafka → Flink keyed session processing → window aggregation → ClickHouse
```

Each customer session generates multiple e-commerce events including
product views, cart additions, checkout events, purchases, and session
completion events.

---

## Load Test Results

| Target Sessions/s | Actual Sessions/s | Events/s | Kafka Lag Behavior |
|---:|---:|---:|---|
| 10 | ~10 | 68.3 | No observed pressure |
| 100 | ~96.7 | 685.6 | No observed pressure |
| 500 | 417.3 | 2,933.3 | Lag drained to zero |
| 750 | 616.7 | 4,325.9 | Lag decreased during/after test |
| 1000 | 859.6 | 6,035.8 | Near capacity; lag remained recoverable |
| 1400 | ~942 | 6,621.2 | Persistent lag growth |
| Unlimited | 2,680.8 | 18,829.0 | Pipeline overloaded |

The maximum-throughput producer test generated approximately
**18.8K events/sec**.

At this load, the Flink keyed session-processing operator reached
**100% busy time**, and the Kafka source experienced approximately
**91% backpressure**.

---

## Sustainable Throughput

The local Flink deployment sustained approximately **6K events/sec**
before persistent Kafka consumer lag became visible above this range.

At approximately **6.6K events/sec**, Kafka lag increased throughout
the test, indicating that events were entering Kafka faster than the
conversion pipeline could process them.

After load generation stopped, Flink continued processing the buffered
Kafka records until consumer lag returned to zero.

This demonstrates Kafka's role as a durable buffer between event
producers and downstream stream processors.

---

## Parallelism Comparison

A controlled test was performed at approximately **6.6K generated
events/sec**.

| Metric | Parallelism 1 | Parallelism 3 |
|---|---:|---:|
| Input Rate | ~6,628 events/sec | ~6,621 events/sec |
| Keyed Process Busy | 100% | 79% |
| Source Backpressure | 88% | 71% |

Increasing parallelism from 1 to 3 reduced pressure on the stateful
session-processing operator.

Scaling was not linear because distributed processing introduces
additional overhead including network shuffling, serialization,
state management, checkpointing, and Python/JVM communication.

---

## Kafka Consumer Lag

Kafka consumer lag was monitored during controlled load tests.

At approximately **6.6K events/sec**, total lag increased from roughly
**64K records to 116K records** during sustained load, indicating that
the Flink conversion pipeline was falling behind the producer.

After load generation stopped, the backlog decreased as Flink
continued consuming buffered records from Kafka.

At lower event rates, including approximately **2.9K** and
**4.3K events/sec**, lag decreased and eventually returned to zero.

At approximately **6.0K events/sec**, the pipeline operated near the
observed performance knee, with lag remaining recoverable.

---

## Partition Distribution

Kafka consumer lag remained relatively balanced across the three
partitions during load testing.

For example, one observed lag snapshot contained approximately:

| Partition | Lag |
|---:|---:|
| 0 | 6,815 |
| 1 | 6,782 |
| 2 | 6,752 |

This indicates that using `user_id` as the Kafka message key provided
a reasonably balanced partition distribution for the simulated
workload.

---

## Backpressure

Under low and moderate load, Flink reported little or no backpressure.

During the maximum-throughput test of approximately **18.8K
events/sec**, the stateful keyed session-processing operator reached
100% busy time.

The upstream Kafka source reported approximately **91% backpressure**,
indicating that downstream processing could no longer accept records
at the rate they were being consumed.

This demonstrated Flink's backpressure mechanism, where downstream
processing pressure propagates toward upstream operators.

---

## Hot-Key Optimization

Initial load testing identified a hot-key bottleneck in the final
conversion aggregation.

The original implementation used a constant aggregation key:

```python
.key_by(lambda value: "conversion")
```

Every completed session was therefore assigned the same logical key.
Although the Flink job used a parallelism of three, all conversion
summaries were routed to a single downstream subtask.

During testing, the final window operator reported approximately
**100% data skew**.

Subtask metrics confirmed the imbalance. In one test, the final
operator received approximately:

```text
Subtask 0 → 2,901 records
Subtask 1 →     0 records
Subtask 2 →     0 records
```

### Optimization

The conversion pipeline was redesigned to retain the session ID in
each completed session summary and partition the final processing by
`session_id`:

```python
.key_by(lambda value: value[1])
```

This gives Flink a large number of distinct keys that can be
distributed across the available keyed subtasks.

The resulting architecture is:

```text
Completed Sessions
        ↓
 key_by(session_id)
        ↓
 ┌──────┼──────┐
 ↓      ↓      ↓
Task 0 Task 1 Task 2
 ↓      ↓      ↓
Session-level window results
        ↓
    ClickHouse
        ↓
Global SUM aggregation
```

After the change, observed data skew in the final window operator
decreased from approximately **100% to 2%** during testing.

The other pipeline stages also remained well distributed, with
observed data skew of approximately:

| Operator | Observed Data Skew |
|---|---:|
| Kafka source / preprocessing | 6% |
| Keyed session processing | 5% |
| Final window processing | 2% |

This demonstrates that increasing operator parallelism alone does not
guarantee distributed execution. The keying strategy must also provide
enough key cardinality for Flink to distribute records across
subtasks.

### Tradeoff

The optimization moves part of the global aggregation responsibility
from Flink to ClickHouse.

Instead of producing a single global conversion row per time window,
Flink now produces distributed session-level window results.

ClickHouse reconstructs the global conversion metrics using:

```sql
SELECT
    sum(sessions),
    sum(viewed),
    sum(added_to_cart),
    sum(checked_out),
    sum(purchased)
FROM conversion_windows;
```

This removes the single global Flink hot key but produces more
intermediate rows for ClickHouse.

A production implementation could further optimize this design using
multi-stage partial aggregation and batched sink writes.

---

## Fault-Tolerance Test

Flink checkpointing was configured with a **10-second checkpoint
interval** and persistent Docker-backed checkpoint storage.

During testing, a TaskManager running active stream-processing tasks
was deliberately stopped.

Flink restored the job from the latest completed checkpoint and
rescheduled the affected tasks onto the surviving TaskManager.

Kafka continued buffering incoming events during the worker failure.

After recovery, the Flink job returned to the `RUNNING` state and
continued completing checkpoints.

This demonstrated state recovery and worker-level fault tolerance
without losing the durable Kafka source event stream.

---

## Horizontal Scaling

The Flink deployment was scaled from one TaskManager to two
TaskManagers.

Each TaskManager was configured with three task slots, providing six
total slots across the local cluster.

The conversion stream used a parallelism of three, allowing keyed
session processing to execute across multiple subtasks.

Events are redistributed using:

```python
.key_by(lambda event: event["session_id"])
```

This ensures that all events belonging to the same session are routed
to the same keyed state partition while different sessions can be
processed concurrently.

A worker-failure experiment was also performed with two TaskManagers.
One TaskManager executing active processing tasks was deliberately
stopped while the second remained available.

Flink restored the affected computation from a completed checkpoint
and rescheduled work onto the surviving worker.

---

## Load Generator

The Python event simulator supports three execution modes.

### Demo Mode

```powershell
python simulator/simulator.py
```

Generates events slowly so individual customer sessions can be
observed manually.

### Controlled Load

```powershell
python simulator/simulator.py --sessions-per-second 500 --duration 30
```

Attempts to generate a specified number of customer sessions per
second and reports the measured session and event rates.

### Maximum Throughput

```powershell
python simulator/simulator.py --max-throughput --duration 30
```

Generates events without intentional rate limiting to measure the
maximum throughput of the local producer.

The maximum-throughput test generated approximately:

- **80,437 customer sessions**
- **564,955 events**
- **2,680.8 sessions/sec**
- **18,829 events/sec**

over a 30-second test.

The load generator uses the asynchronous `confluent-kafka` producer.
Messages are queued to librdkafka and delivered to Kafka asynchronously
rather than flushing after every event.

---

## Key Findings

The experiments demonstrated several important streaming-system
behaviors:

1. Kafka successfully buffered events when Flink processing fell
   behind the producer.

2. Increasing Flink parallelism from 1 to 3 reduced pressure on the
   stateful keyed-processing operator.

3. Kafka partition distribution remained balanced under high event
   volume.

4. The local conversion pipeline sustained approximately **6K
   events/sec** before persistent consumer lag appeared above that
   range.

5. Maximum producer throughput reached approximately **18.8K
   events/sec**, which saturated the stateful Flink operator and
   produced significant upstream backpressure.

6. Persistent Flink checkpoints enabled state recovery after a
   TaskManager failure.

7. Scaling from one to two TaskManagers demonstrated horizontal worker
   scaling and task rescheduling.

8. Load testing identified a constant-key aggregation bottleneck that
   produced approximately **100% data skew**.

9. Redesigning the aggregation around `session_id` reduced observed
   final-stage data skew from approximately **100% to 2%**.

---

## Limitations

These benchmarks were performed on a single development machine using
Docker Desktop and should not be interpreted as production-scale
capacity measurements.

Performance is affected by:

- Host CPU and memory
- Docker Desktop overhead
- Python and PyFlink execution overhead
- Single Kafka broker
- Local Docker networking
- Flink checkpoint frequency
- Event complexity
- Python/JVM communication
- ClickHouse sink implementation
- Other workloads running on the host machine

The current ClickHouse sink uses HTTP inserts and does not provide a
transactional exactly-once sink guarantee.

Therefore, Flink's checkpoint recovery should not be interpreted as
end-to-end exactly-once processing across the entire pipeline.

The hot-key optimization also increases the number of intermediate
rows written to ClickHouse. A production implementation would likely
use batched writes and multi-stage partial aggregation to reduce sink
overhead.

These benchmarks are intended to evaluate scaling behavior, fault
tolerance, backpressure, partition distribution, data skew, and
pipeline bottlenecks rather than establish production capacity.