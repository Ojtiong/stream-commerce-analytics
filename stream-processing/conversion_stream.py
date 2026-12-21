import json
from datetime import datetime, timezone
from urllib import request
from urllib.parse import quote

from pyflink.common import (
    Duration,
    SimpleStringSchema,
    Time,
    Types,
    WatermarkStrategy,
)
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.state import ValueStateDescriptor
from pyflink.datastream.connectors.kafka import (
    KafkaOffsetsInitializer,
    KafkaSource,
)
from pyflink.datastream.functions import (
    KeyedProcessFunction,
    ProcessWindowFunction,
)
from pyflink.datastream.window import TumblingEventTimeWindows

class EventTimestampAssigner(TimestampAssigner):

    def extract_timestamp(self, event, record_timestamp):
        timestamp = datetime.fromisoformat(event["timestamp"])

        return int(timestamp.timestamp() * 1000)

class SessionFunnelProcessFunction(KeyedProcessFunction):

    def open(self, runtime_context):
        self.viewed = runtime_context.get_state(
            ValueStateDescriptor(
                "viewed",
                Types.BOOLEAN(),
            )
        )

        self.added_to_cart = runtime_context.get_state(
            ValueStateDescriptor(
                "added_to_cart",
                Types.BOOLEAN(),
            )
        )

        self.checked_out = runtime_context.get_state(
            ValueStateDescriptor(
                "checked_out",
                Types.BOOLEAN(),
            )
        )

        self.purchased = runtime_context.get_state(
            ValueStateDescriptor(
                "purchased",
                Types.BOOLEAN(),
            )
        )

    def process_element(self, event, ctx):
        event_type = event["event_type"]

        if event_type == "product_viewed":
            self.viewed.update(True)

        elif event_type == "item_added_to_cart":
            self.added_to_cart.update(True)

        elif event_type == "checkout_started":
            self.checked_out.update(True)

        elif event_type == "order_completed":
            self.purchased.update(True)

        elif event_type == "session_ended":
            yield (
                event["timestamp"],
                event["session_id"],
                1,
                1 if self.viewed.value() else 0,
                1 if self.added_to_cart.value() else 0,
                1 if self.checked_out.value() else 0,
                1 if self.purchased.value() else 0,
            )

            self.viewed.clear()
            self.added_to_cart.clear()
            self.checked_out.clear()
            self.purchased.clear()

class SessionTimestampAssigner(TimestampAssigner):

    def extract_timestamp(self, value, record_timestamp):
        timestamp = datetime.fromisoformat(value[0])

        return int(timestamp.timestamp() * 1000)

class ConversionWindowProcessFunction(ProcessWindowFunction):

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
                window_start.strftime(
                    "%Y-%m-%d %H:%M:%S.%f"
                )[:-3],
                window_end.strftime(
                    "%Y-%m-%d %H:%M:%S.%f"
                )[:-3],
                element[2],
                element[3],
                element[4],
                element[5],
                element[6],
            )

def write_to_clickhouse(value):
    (
        window_start,
        window_end,
        sessions,
        viewed,
        added_to_cart,
        checked_out,
        purchased,
    ) = value

    row = {
        "window_start": window_start,
        "window_end": window_end,
        "sessions": sessions,
        "viewed": viewed,
        "added_to_cart": added_to_cart,
        "checked_out": checked_out,
        "purchased": purchased,
    }

    query = (
        "INSERT INTO stream_commerce.conversion_windows "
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

    env.set_parallelism(3)

    source = (
        KafkaSource.builder()
        .set_bootstrap_servers("kafka:29092")
        .set_topics("ecommerce-events")
        .set_group_id("flink-conversion-consumer")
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

    event_watermarks = (
        WatermarkStrategy
        .for_bounded_out_of_orderness(
            Duration.of_seconds(2)
        )
        .with_timestamp_assigner(
            EventTimestampAssigner()
        )
    )

    events = events.assign_timestamps_and_watermarks(
        event_watermarks
    )

    session_summaries = (
        events
        .key_by(
            lambda event: event["session_id"]
        )
        .process(
            SessionFunnelProcessFunction()
        )
    )

    session_watermarks = (
        WatermarkStrategy
        .for_bounded_out_of_orderness(
            Duration.of_seconds(2)
        )
        .with_timestamp_assigner(
            SessionTimestampAssigner()
        )
    )

    session_summaries = (
        session_summaries
        .assign_timestamps_and_watermarks(
            session_watermarks
        )
    )

    conversion_metrics = (
        session_summaries
        .key_by(
            lambda value: value[1]
        )
        .window(
            TumblingEventTimeWindows.of(
                Time.seconds(10)
            )
        )
        .reduce(
            lambda current, new: (
                new[0],
                current[1],
                current[2] + new[2],
                current[3] + new[3],
                current[4] + new[4],
                current[5] + new[5],
                current[6] + new[6],
            ),
            ConversionWindowProcessFunction(),
        )
    )

    output = conversion_metrics.map(
        write_to_clickhouse
    )

    output.print()

    env.execute("E-Commerce Conversion Stream")


if __name__ == "__main__":
    main()