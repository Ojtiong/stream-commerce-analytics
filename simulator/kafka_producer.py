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


def send_event(event: Event) -> None:
    payload = json.dumps(
        event.to_dict()
    )

    while True:
        try:
            producer.produce(
                topic=KAFKA_TOPIC,
                key=event.user_id,
                value=payload,
                callback=delivery_report,
            )

            break

        except BufferError:
            # The local producer queue is full.
            # Give librdkafka time to deliver queued
            # messages before trying again.
            producer.poll(0.1)

    # Serve delivery callbacks without blocking.
    producer.poll(0)