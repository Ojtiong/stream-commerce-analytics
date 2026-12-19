import json
from datetime import datetime, timezone
from urllib import request
from urllib.parse import quote

from pyflink.common import (
    Duration,
    SimpleStringSchema,
    Time,
    WatermarkStrategy,
)
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.functions import ProcessWindowFunction
from pyflink.datastream.window import TumblingEventTimeWindows
from pyflink.datastream.connectors.kafka import (
    KafkaOffsetsInitializer,
    KafkaSource,
)


class EventTimestampAssigner(TimestampAssigner):

    def extract_timestamp(self, event, record_timestamp):
        timestamp = datetime.fromisoformat(event["timestamp"])

        return int(timestamp.timestamp() * 1000)


def event_to_activity_metric(event):
    event_type = event["event_type"]

    if event_type == "session_started":
        return ("activity", 1, 0, 0, 0, 0)

    if event_type == "product_viewed":
        return ("activity", 0, 1, 0, 0, 0)

    if event_type == "item_added_to_cart":
        return ("activity", 0, 0, 1, 0, 0)

    if event_type == "checkout_started":
        return ("activity", 0, 0, 0, 1, 0)

    if event_type == "order_completed":
        return ("activity", 0, 0, 0, 0, 1)

    return ("activity", 0, 0, 0, 0, 0)


class ActivityWindowProcessFunction(ProcessWindowFunction):

    def process(self, key, context, elements):
        for element in elements:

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
                element[1],
                element[2],
                element[3],
                element[4],
                element[5],
            )


def write_to_clickhouse(value):
    (
        window_start,
        window_end,
        sessions,
        product_views,
        add_to_carts,
        checkouts,
        orders,
    ) = value

    row = {
        "window_start": window_start,
        "window_end": window_end,
        "sessions": sessions,
        "product_views": product_views,
        "add_to_carts": add_to_carts,
        "checkouts": checkouts,
        "orders": orders,
    }

    query = (
        "INSERT INTO stream_commerce.activity_windows "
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
        .set_group_id("flink-activity-consumer")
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
        .with_timestamp_assigner(
            EventTimestampAssigner()
        )
    )

    events = events.assign_timestamps_and_watermarks(
        watermark_strategy
    )

    activity_events = events.filter(
        lambda event: event["event_type"] in {
            "session_started",
            "product_viewed",
            "item_added_to_cart",
            "checkout_started",
            "order_completed",
        }
    )

    activity_metrics = activity_events.map(
        event_to_activity_metric
    )

    window_metrics = (
        activity_metrics
        .key_by(lambda value: value[0])
        .window(
            TumblingEventTimeWindows.of(
                Time.seconds(10)
            )
        )
        .reduce(
            lambda current, new: (
                "activity",
                current[1] + new[1],
                current[2] + new[2],
                current[3] + new[3],
                current[4] + new[4],
                current[5] + new[5],
            ),
            ActivityWindowProcessFunction(),
        )
    )

    output = window_metrics.map(
        write_to_clickhouse
    )

    output.print()

    env.execute("E-Commerce Activity Stream")


if __name__ == "__main__":
    main()