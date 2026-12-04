import json

from pyflink.common import SimpleStringSchema, WatermarkStrategy
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (
    KafkaOffsetsInitializer,
    KafkaSource,
)


def main():
    env = StreamExecutionEnvironment.get_execution_environment()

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

    stream = env.from_source(
        source,
        WatermarkStrategy.no_watermarks(),
        "Kafka Ecommerce Events",
    )

    events = stream.map(
        lambda value: json.loads(value)
    )

    orders = events.filter(
        lambda event: event["event_type"] == "order_completed"
    )

    order_totals = orders.map(
        lambda event: (
            "revenue",
            float(event["properties"]["total"])
        )
    )

    revenue = (
        order_totals
        .key_by(lambda value: value[0])
        .reduce(
            lambda current, new: (
                "revenue",
                round(current[1] + new[1], 2)
            )
        )
    )

    revenue.print()
    
    env.execute("E-Commerce Order Stream")


if __name__ == "__main__":
    main()