import time

from datetime import datetime, timezone
from customer import simulate_customer_session
from kafka_producer import producer, send_event


def run_simulator():
    print("Starting customer simulator...")
    print("Press Ctrl+C to stop.\n")

    try:
        while True:
            events = simulate_customer_session()

            for event in events:
                event.timestamp = datetime.now(timezone.utc).isoformat()
                
                send_event(event)

                print(
                    f"{event.user_id} -> "
                    f"{event.event_type}"
                )

                time.sleep(0.5)

            print()

            time.sleep(1)

    except KeyboardInterrupt:
        print("\nStopping simulator...")

    finally:
        producer.flush()
        print("Simulator stopped.")


if __name__ == "__main__":
    run_simulator()