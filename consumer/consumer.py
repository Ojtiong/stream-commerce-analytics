import json

from confluent_kafka import Consumer, KafkaError


KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "ecommerce-events"
CONSUMER_GROUP = "debug-consumer"


consumer = Consumer(
    {
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "group.id": CONSUMER_GROUP,
        "auto.offset.reset": "earliest",
    }
)

consumer.subscribe([KAFKA_TOPIC])


def run_consumer():
    print(f"Listening to {KAFKA_TOPIC}...")
    print("Press Ctrl+C to stop.\n")

    try:
        while True:
            message = consumer.poll(1.0)

            if message is None:
                continue

            if message.error():
                if message.error().code() == KafkaError._PARTITION_EOF:
                    continue

                print(f"Consumer error: {message.error()}")
                continue

            event = json.loads(message.value().decode("utf-8"))

            print(
                f"{event['timestamp']} | "
                f"{event['user_id']} -> "
                f"{event['event_type']} "
                f"[partition {message.partition()}]"
            )

    except KeyboardInterrupt:
        print("\nStopping consumer...")

    finally:
        consumer.close()
        print("Consumer stopped.")


if __name__ == "__main__":
    run_consumer()