import sys
from pathlib import Path

SIMULATOR_DIR = (
    Path(__file__).resolve().parents[1]
    / "simulator"
)

sys.path.insert(
    0,
    str(SIMULATOR_DIR),
)

from customer import simulate_customer_session
from events import create_event


def test_session_starts_and_ends_correctly():
    events = simulate_customer_session()

    assert len(events) >= 3

    assert events[0].event_type == "session_started"
    assert events[-1].event_type == "session_ended"


def test_session_uses_consistent_ids():
    events = simulate_customer_session()

    user_ids = {
        event.user_id
        for event in events
    }

    session_ids = {
        event.session_id
        for event in events
    }

    assert len(user_ids) == 1
    assert len(session_ids) == 1


def test_every_event_has_unique_event_id():
    events = simulate_customer_session()

    event_ids = [
        event.event_id
        for event in events
    ]

    assert len(event_ids) == len(set(event_ids))


def test_every_session_views_a_product():
    events = simulate_customer_session()

    product_views = [
        event
        for event in events
        if event.event_type == "product_viewed"
    ]

    assert len(product_views) >= 1
    assert len(product_views) <= 5


def test_order_requires_checkout():
    for _ in range(100):
        events = simulate_customer_session()

        event_types = [
            event.event_type
            for event in events
        ]

        if "order_completed" in event_types:
            assert "checkout_started" in event_types

            assert (
                event_types.index("checkout_started")
                < event_types.index("order_completed")
            )


def test_order_has_valid_properties():
    orders_checked = 0

    for _ in range(200):
        events = simulate_customer_session()

        orders = [
            event
            for event in events
            if event.event_type == "order_completed"
        ]

        for order in orders:
            assert order.properties["total"] > 0
            assert order.properties["item_count"] > 0
            assert len(
                order.properties["product_ids"]
            ) == order.properties["item_count"]

            assert order.properties["order_id"].startswith(
                "order_"
            )

            orders_checked += 1

    assert orders_checked > 0


def test_create_event_serializes_to_dict():
    event = create_event(
        event_type="session_started",
        user_id="user_test",
        session_id="session_test",
    )

    result = event.to_dict()

    assert result["event_type"] == "session_started"
    assert result["user_id"] == "user_test"
    assert result["session_id"] == "session_test"

    assert isinstance(
        result["properties"],
        dict,
    )

    assert result["event_id"]
    assert result["timestamp"]