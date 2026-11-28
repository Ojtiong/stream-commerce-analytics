import random
from uuid import uuid4

from events import create_event
from products import PRODUCTS

ADD_TO_CART_PROBABILITY = 0.40
CHECKOUT_PROBABILITY = 0.65
PURCHASE_PROBABILITY = 0.75

def generate_user_id() -> str:
    return f"user_{random.randint(1, 1000):04d}"


def generate_session_id() -> str:
    return f"session_{uuid4()}"


def simulate_customer_session():
    user_id = generate_user_id()
    session_id = generate_session_id()

    events = []
    cart = []

    # Start session
    events.append(
        create_event(
            event_type="session_started",
            user_id=user_id,
            session_id=session_id,
        )
    )

    # Customer views between 1 and 5 products
    products_to_view = random.sample(
        PRODUCTS,
        k=random.randint(1, min(5, len(PRODUCTS))),
    )

    for product in products_to_view:

        events.append(
            create_event(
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
        )

        # Customer may add this product to cart
        if random.random() <= ADD_TO_CART_PROBABILITY:
            cart.append(product)

            events.append(
                create_event(
                    event_type="item_added_to_cart",
                    user_id=user_id,
                    session_id=session_id,
                    properties={
                        "product_id": product["product_id"],
                        "product_name": product["name"],
                        "price": product["price"],
                        "quantity": 1,
                    },
                )
            )

    # Nothing was added to cart
    if not cart:
        events.append(
            create_event(
                event_type="session_ended",
                user_id=user_id,
                session_id=session_id,
            )
        )

        return events

    # Customer may abandon cart
    if random.random() > CHECKOUT_PROBABILITY:
        events.append(
            create_event(
                event_type="session_ended",
                user_id=user_id,
                session_id=session_id,
            )
        )

        return events

    cart_total = round(
        sum(product["price"] for product in cart),
        2,
    )

    events.append(
        create_event(
            event_type="checkout_started",
            user_id=user_id,
            session_id=session_id,
            properties={
                "cart_total": cart_total,
                "item_count": len(cart),
            },
        )
    )

    # Customer may abandon checkout
    if random.random() > PURCHASE_PROBABILITY:
        events.append(
            create_event(
                event_type="session_ended",
                user_id=user_id,
                session_id=session_id,
            )
        )

        return events

    # Purchase
    events.append(
        create_event(
            event_type="order_completed",
            user_id=user_id,
            session_id=session_id,
            properties={
                "order_id": f"order_{uuid4()}",
                "total": cart_total,
                "item_count": len(cart),
                "product_ids": [
                    product["product_id"]
                    for product in cart
                ],
            },
        )
    )

    events.append(
        create_event(
            event_type="session_ended",
            user_id=user_id,
            session_id=session_id,
        )
    )

    return events