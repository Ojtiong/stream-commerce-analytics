import json
from urllib import request
from urllib.parse import quote
from datetime import datetime, timezone

from pyflink.common import (
    Duration,
    SimpleStringSchema,
    Time,
    WatermarkStrategy,
)
from pyflink.datastream.functions import ProcessWindowFunction
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.window import TumblingEventTimeWindows
from pyflink.datastream.connectors.kafka import (
    KafkaOffsetsInitializer,
    KafkaSource,
)

class EventTimestampAssigner(TimestampAssigner):

    def extract_timestamp(self, event, record_timestamp):
        timestamp = datetime.fromisoformat(event["timestamp"])

        return int(timestamp.timestamp() * 1000)

class RevenueWindowProcessFunction(ProcessWindowFunction):

    def process(self, key, context, elements):
        for element in elements:
            revenue = element[1]
            order_count = element[2]

            window_start = datetime.fromtimestamp(
                context.window().start / 1000,
                tz=timezone.utc,
            )

            window_end = datetime.fromtimestamp(
                context.window().end / 1000,
                tz=timezone.utc,
            )

            yield (
                window_start.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
                window_end.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
                round(revenue, 2),
                order_count,
            )

def write_to_clickhouse(value):
    window_start, window_end, revenue, order_count = value

    row = {
        "window_start": window_start,
        "window_end": window_end,
        "revenue": revenue,
        "order_count": order_count,
    }

    query = (
        "INSERT INTO stream_commerce.revenue_windows "
        "FORMAT JSONEachRow"
    )

    url = (
        "http://clickhouse:8123/"
        "?user=analytics"
        "&password=analytics"
        f"&query={quote(query)}"
    )

    data = (json.dumps(row) + "\n").encode("utf-8")

    req = request.Request(
        url,
        data=data,
        method="POST",
    )

    with request.urlopen(req, timeout=5) as response:
        if response.status != 200:
            raise RuntimeError(
                f"ClickHouse insert failed: {response.status}"
            )

    return value

def main():
    env = StreamExecutionEnvironment.get_execution_environment()

    env.enable_checkpointing(10000)

    env.set_parallelism(1)

    source = (
        KafkaSource.builder()
        .set_bootstrap_servers("kafka:29092")
        .set_topics("ecommerce-events")
        .set_group_id("flink-ecommerce-consumer")
        .set_starting_offsets(KafkaOffsetsInitializer.latest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    raw_stream = env.from_source(
        source,
        WatermarkStrategy.no_watermarks(),
        "Kafka Ecommerce Events",
    )

    events = raw_stream.map(
        lambda value: json.loads(value)
    )

    watermark_strategy = (
        WatermarkStrategy
        .for_bounded_out_of_orderness(
            Duration.of_seconds(2)
        )
        .with_timestamp_assigner(EventTimestampAssigner())
    )

    events = events.assign_timestamps_and_watermarks(
        watermark_strategy
    )

    orders = events.filter(
        lambda event: event["event_type"] == "order_completed"
    )

    order_metrics = orders.map(
        lambda event: (
            "revenue",
            float(event["properties"]["total"]),
            1,
        )
    )

    window_metrics = (
        order_metrics
        .key_by(lambda value: value[0])
        .window(
            TumblingEventTimeWindows.of(
                Time.seconds(10)
            )
        )
        .reduce(
            lambda current, new: (
                "revenue",
                round(current[1] + new[1], 2),
                current[2] + new[2],
            ),
            RevenueWindowProcessFunction(),
        )
    )

    clickhouse_output = window_metrics.map(
        write_to_clickhouse
    )

    #debugging: print the window metrics to the console
    clickhouse_output.print()
    
    env.execute("E-Commerce Order Stream")


if __name__ == "__main__":
    main()