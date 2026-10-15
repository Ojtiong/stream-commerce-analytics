import json

from confluent_kafka import Producer

from events import Event


KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "ecommerce-events"


producer = Producer(
    {
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
    }
)


def delivery_report(err, msg):
    if err is not None:
        print(f"Delivery failed: {err}")
    else:
        print(
            f"Delivered to {msg.topic()} "
            f"[partition {msg.partition()}] "
            f"at offset {msg.offset()}"
        )


def send_event(event: Event) -> None:
    producer.produce(
        topic=KAFKA_TOPIC,
        key=event.user_id,
        value=json.dumps(event.to_dict()),
        callback=delivery_report,
    )

    producer.poll(0)