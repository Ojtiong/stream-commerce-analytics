import random
import time

from uuid import uuid4
from events import create_event
from kafka_producer import producer, send_event


PRODUCTS = [
    {
        "product_id": "product_001",
        "name": "Mechanical Keyboard",
        "category": "electronics",
        "price": 89.99,
    },
    {
        "product_id": "product_002",
        "name": "Wireless Mouse",
        "category": "electronics",
        "price": 49.99,
    },
    {
        "product_id": "product_003",
        "name": "USB-C Hub",
        "category": "electronics",
        "price": 39.99,
    },
    {
        "product_id": "product_004",
        "name": "27-inch Monitor",
        "category": "electronics",
        "price": 249.99,
    },
    {
        "product_id": "product_005",
        "name": "Laptop Stand",
        "category": "accessories",
        "price": 34.99,
    },
]


def generate_user_id() -> str:
    return f"user_{random.randint(1, 1000):04d}"


def generate_session_id() -> str:
    return f"session_{uuid4()}"


def simulate_product_view():
    user_id = generate_user_id()
    session_id = generate_session_id()
    product = random.choice(PRODUCTS)

    return create_event(
        event_type="product_viewed",
        user_id=user_id,
        session_id=session_id,
        properties={
            "product_id": product["product_id"],
            "product_name": product["name"],
            "category": product["category"],
            "price": product["price"],
        },
    )


def run_simulator():
    print("Starting customer simulator...")
    print("Press Ctrl+C to stop.\n")

    try:
        while True:
            event = simulate_product_view()
            send_event(event)
            print(
                f"{event.user_id} -> "
                f"{event.event_type} -> "
                f"{event.properties['product_name']}"
            )
            time.sleep(1)

    except KeyboardInterrupt:
        print("\nSimulator stopped.")

    finally:
        producer.flush()
        print("Simulator stopped.")


if __name__ == "__main__":
    run_simulator()