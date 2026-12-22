# Stream Processing Benchmarks

## Overview

This document records the final v1 performance benchmark plus earlier diagnostic experiments covering parallelism, backpressure, partition distribution, hot-key behavior, fault tolerance, horizontal scaling, and sink design.

The final benchmark was performed locally using Docker Desktop and measures **30-second burst handling and backlog recovery**, not sustained zero-lag production capacity.

## Final v1 Benchmark Environment

- Apache Kafka with 3 partitions
- Apache Flink 2.1.1
- 3 Flink TaskManagers
- 3 task slots per TaskManager
- 9 total task slots
- Stream parallelism: 3
- Flink checkpoint interval: 10 seconds
- ClickHouse analytical storage
- Python event simulator using `confluent-kafka`
- Immediate HTTP writes to ClickHouse

## Methodology

The standardized runner is:

```powershell
.\scripts\run-benchmark.ps1
```

Each run begins only when conversion-consumer lag is zero, generates events for 30 seconds, samples total Kafka lag every 10 seconds, and monitors recovery for 180 seconds. Results are stored in `benchmark-results/benchmark-results.csv`.

```text
Load duration:          30 seconds
Lag sampling interval:  10 seconds
Observation window:     180 seconds
Starting Kafka lag:     0
```

Kafka consumer-group lag reflects committed consumer progress and is used as a sampled backlog/recovery indicator rather than a precise measurement of records currently executing inside Flink.

## Final v1 Results

| Mode | Target Sessions/s | Actual Sessions/s | Events/s | Total Events | Peak Kafka Lag | Recovery |
|---|---:|---:|---:|---:|---:|---|
| Controlled | 500 | 449.0 | 3,159.3 | 94,786 | 69,787 | ~70s |
| Controlled | 750 | 622.8 | 4,385.5 | 131,664 | 128,896 | ~90s |
| Controlled | 1000 | 808.8 | 5,679.6 | 170,426 | 165,209 | ~120s |
| Controlled | 1250 | 915.7 | 6,428.0 | 192,854 | 192,854 | ~140s |
| Controlled | 1500 | 957.8 | **6,732.5** | 201,987 | 201,987 | ~170s |
| Maximum | Unlimited | **3,340.9** | **23,452.0** | 704,571 | 704,571 | Not within 180s |

All controlled workloads recovered to zero Kafka lag within the observation window. The highest controlled run averaged **6,732.5 events/sec** and recovered at approximately 170 seconds from benchmark start.

These figures represent **recoverable burst throughput**, not sustained zero-lag throughput. Every controlled run accumulated temporary lag while the producer was active.

## Maximum-Throughput Producer Test

The unrestricted producer generated:

```text
100,371 customer sessions
704,571 events
3,340.9 sessions/sec
23,452.0 events/sec
```

Observed lag increased to **704,571 records** at the end of event generation. After the producer stopped, the backlog decreased but remained at approximately **386,571 records** at 180 seconds, so recovery was not observed within the standardized window.

The **23.5K events/sec** figure is producer generation throughput, not Flink processing throughput.

## Controlled Recovery Summary

| Events/s | Approx. Recovery Point |
|---:|---:|
| 3,159.3 | 70s |
| 4,385.5 | 90s |
| 5,679.6 | 120s |
| 6,428.0 | 140s |
| 6,732.5 | 170s |

As controlled burst intensity increased, both peak lag and recovery time increased.

## Historical Diagnostic Experiments

The following experiments were performed earlier during development, sometimes with one or two TaskManagers. They are retained because they document the process used to diagnose and improve the final architecture.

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

## ClickHouse Batching Experiment

A simple in-memory Python batching implementation was evaluated to reduce HTTP request count from the distributed conversion output. Under sustained traffic, batches frequently reached their configured size, but partial batches could remain buffered indefinitely when the stream became idle because no new record arrived to trigger the age check.

This caused dashboard discrepancies such as `Activity Sessions Started != Conversion Sessions` and `Activity Orders != Conversion Purchased`. The batching implementation was therefore reverted in favor of immediate writes. A production implementation would require true timer-based flushing, checkpoint-aware state, and appropriate recovery semantics.

---

## Key Findings

1. Kafka successfully buffered events when Flink processing fell behind the producer.
2. The final v1 deployment recovered from 30-second controlled bursts of up to approximately **6.7K events/sec** within 180 seconds.
3. Recoverable burst throughput is not equivalent to sustained zero-lag throughput.
4. Maximum measured producer throughput reached approximately **23.5K events/sec**, which overloaded the downstream pipeline.
5. Increasing Flink parallelism from 1 to 3 reduced pressure on the keyed-processing stage in diagnostic testing.
6. Kafka partition distribution remained reasonably balanced under load.
7. Persistent checkpoints enabled state recovery after a TaskManager failure.
8. A constant aggregation key produced approximately **100% data skew**.
9. Repartitioning conversion work by `session_id` reduced observed final-stage skew from approximately **100% to 2%**.
10. Unmanaged Python batching reduced sink request overhead but introduced indefinite tail latency during idle periods, so it was rejected.

## Limitations

These benchmarks were performed on a single development machine using Docker Desktop and should not be interpreted as production-scale capacity measurements.

Performance is affected by host CPU and memory, Docker Desktop overhead, Python/PyFlink overhead, a single Kafka broker, local networking, checkpoint frequency, event complexity, Python/JVM communication, ClickHouse sink behavior, and other host workloads.

The final benchmark measures **30-second bursts followed by recovery**, not the maximum rate that can be sustained indefinitely with zero Kafka lag.

Kafka consumer-group lag reflects committed offsets. Because Flink offset commits are associated with checkpoint progress, sampled lag can remain flat between commits even while records are being processed internally.

The current ClickHouse HTTP sink is not transactional and does not provide end-to-end exactly-once delivery. The hot-key optimization also increases intermediate ClickHouse rows; a production design could use multi-stage partial aggregation and a checkpoint-aware or transactional batched sink.

The **23.5K events/sec** maximum-throughput result measures producer generation capacity and should not be interpreted as downstream Flink processing throughput.

These benchmarks are intended to evaluate burst handling, recovery, scaling behavior, fault tolerance, backpressure, partition distribution, data skew, and pipeline bottlenecks rather than establish production capacity.
