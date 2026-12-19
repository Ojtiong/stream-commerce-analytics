import argparse
import time

from datetime import datetime, timezone
from customer import simulate_customer_session
from kafka_producer import producer, send_event


def run_simulator(
    sessions_per_second=None,
    duration=None,
    max_throughput=False,
):
    load_mode = (
        sessions_per_second is not None
        or max_throughput
    )

    # -------------------------
    # Startup information
    # -------------------------

    if max_throughput:
        print("Starting maximum-throughput load test...")
        print("Target: unlimited")

    elif sessions_per_second is not None:
        print("Starting load test...")
        print(
            f"Target: {sessions_per_second} sessions/sec"
        )

    else:
        print("Starting customer simulator...")
        print("Press Ctrl+C to stop.")

    if duration:
        print(f"Duration: {duration} seconds")
    elif load_mode:
        print("Duration: until Ctrl+C")

    print()

    # -------------------------
    # Statistics
    # -------------------------

    start_time = time.perf_counter()

    session_count = 0
    event_count = 0

    last_report = start_time
    last_report_events = 0

    try:
        while True:
            now = time.perf_counter()

            # Stop automatically if duration was specified.
            if (
                duration is not None
                and now - start_time >= duration
            ):
                break

            session_start = time.perf_counter()

            # Generate one simulated customer session.
            events = simulate_customer_session()

            for event in events:
                event.timestamp = datetime.now(
                    timezone.utc
                ).isoformat()

                send_event(event)

                event_count += 1

                # Normal demo mode:
                # print every event and intentionally run slowly.
                if not load_mode:
                    print(
                        f"{event.user_id} -> "
                        f"{event.event_type}"
                    )

                    time.sleep(0.5)

            session_count += 1

            # -------------------------
            # Normal demo mode
            # -------------------------

            if not load_mode:
                print()
                time.sleep(1)

            # -------------------------
            # Controlled load mode
            # -------------------------

            elif not max_throughput:
                target_session_time = (
                    1.0 / sessions_per_second
                )

                elapsed_session_time = (
                    time.perf_counter()
                    - session_start
                )

                sleep_time = (
                    target_session_time
                    - elapsed_session_time
                )

                if sleep_time > 0:
                    time.sleep(sleep_time)

            # -------------------------
            # Load-test statistics
            # -------------------------

            if load_mode:
                now = time.perf_counter()

                if now - last_report >= 5:
                    interval = (
                        now - last_report
                    )

                    interval_events = (
                        event_count
                        - last_report_events
                    )

                    event_rate = (
                        interval_events
                        / interval
                    )

                    total_elapsed = (
                        now - start_time
                    )

                    session_rate = (
                        session_count
                        / total_elapsed
                    )

                    print(
                        f"[{total_elapsed:6.1f}s] "
                        f"Sessions: {session_count:,} | "
                        f"Events: {event_count:,} | "
                        f"Session Rate: "
                        f"{session_rate:,.1f}/sec | "
                        f"Event Rate: "
                        f"{event_rate:,.1f}/sec"
                    )

                    last_report = now
                    last_report_events = event_count

    except KeyboardInterrupt:
        print("\nStopping simulator...")

    finally:
        # Wait for queued Kafka messages to be delivered.
        producer.flush()

        total_time = (
            time.perf_counter()
            - start_time
        )

        average_event_rate = (
            event_count / total_time
            if total_time > 0
            else 0
        )

        average_session_rate = (
            session_count / total_time
            if total_time > 0
            else 0
        )

        print()
        print("Simulation complete.")
        print(
            f"Duration: "
            f"{total_time:.2f}s"
        )
        print(
            f"Sessions: "
            f"{session_count:,}"
        )
        print(
            f"Events: "
            f"{event_count:,}"
        )
        print(
            f"Average session rate: "
            f"{average_session_rate:,.1f} "
            f"sessions/sec"
        )
        print(
            f"Average event rate: "
            f"{average_event_rate:,.1f} "
            f"events/sec"
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description=(
            "E-commerce event simulator "
            "and Kafka load generator"
        )
    )

    parser.add_argument(
        "--sessions-per-second",
        type=float,
        default=None,
        help=(
            "Target customer sessions "
            "per second"
        ),
    )

    parser.add_argument(
        "--duration",
        type=int,
        default=None,
        help=(
            "Simulation duration "
            "in seconds"
        ),
    )

    parser.add_argument(
        "--max-throughput",
        action="store_true",
        help=(
            "Generate events as fast "
            "as possible"
        ),
    )

    args = parser.parse_args()

    # -------------------------
    # Argument validation
    # -------------------------

    if (
        args.sessions_per_second is not None
        and args.sessions_per_second <= 0
    ):
        parser.error(
            "--sessions-per-second "
            "must be greater than 0"
        )

    if (
        args.duration is not None
        and args.duration <= 0
    ):
        parser.error(
            "--duration must be greater than 0"
        )

    if (
        args.max_throughput
        and args.sessions_per_second is not None
    ):
        parser.error(
            "--max-throughput cannot be used "
            "with --sessions-per-second"
        )

    run_simulator(
        sessions_per_second=(
            args.sessions_per_second
        ),
        duration=args.duration,
        max_throughput=args.max_throughput,
    )