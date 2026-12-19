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

Under low and moderate load, Flink reported little or no
backpressure.

During the maximum-throughput test of approximately **18.8K
events/sec**, the stateful keyed session-processing operator reached
100% busy time.

The upstream Kafka source reported approximately **91% backpressure**,
indicating that downstream processing could no longer accept records
at the rate they were being consumed.

This demonstrated Flink's backpressure mechanism, where downstream
processing pressure propagates toward upstream operators.

---

## Hot-Key Observation

The final conversion aggregation currently uses a constant key:

```python
.key_by(lambda value: "conversion")
```

This routes all conversion summaries to a single logical key and
produces significant data skew in the final window operator.

During testing, the final window operator reported up to **100% data
skew**.

The operator was not the primary bottleneck during the current tests,
but the design represents a potential scalability limitation at higher
throughput.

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

Events were redistributed using:

```python
.key_by(lambda event: event["session_id"])
```

This ensures that all events belonging to the same session are routed
to the same keyed state partition while different sessions can be
processed concurrently.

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
second and reports the measured event rate.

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

7. A constant aggregation key created a hot-key/data-skew condition,
   identifying an opportunity for further optimization.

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
transactional exactly-once sink guarantee. Therefore, Flink's
checkpoint recovery should not be interpreted as end-to-end
exactly-once processing across the entire pipeline.

These benchmarks are intended to evaluate scaling behavior, fault
tolerance, backpressure, partition distribution, and pipeline
bottlenecks rather than establish production capacity.