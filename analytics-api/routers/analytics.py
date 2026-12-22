from fastapi import APIRouter
from fastapi import HTTPException
from database import get_client


router = APIRouter(
    prefix="/analytics",
    tags=["analytics"],
)

@router.get("/revenue")
def get_revenue(range: str = "15m"):
    client = get_client()

    range_minutes = {
        "5m": 5,
        "15m": 15,
        "1h": 60,
    }

    if range == "all":
        result = client.query(
            """
            SELECT
                window_start,
                window_end,
                revenue,
                order_count
            FROM revenue_windows
            ORDER BY window_start
            """
        )

    elif range in range_minutes:
        minutes = range_minutes[range]

        result = client.query(
            f"""
            SELECT
                window_start,
                window_end,
                revenue,
                order_count
            FROM revenue_windows
            WHERE window_start >=
            (
                SELECT max(window_start)
                FROM revenue_windows
            ) - INTERVAL {minutes} MINUTE
            ORDER BY window_start
            """
        )

    else:
        raise HTTPException(
            status_code=400,
            detail="Invalid revenue range",
        )

    return [
        {
            "window_start": row[0],
            "window_end": row[1],
            "revenue": float(row[2]),
            "order_count": row[3],
        }
        for row in result.result_rows
    ]

@router.get("/overview")
def get_overview():
    client = get_client()

    revenue_result = client.query(
        """
        SELECT
            sum(revenue) AS total_revenue,
            sum(order_count) AS total_orders
        FROM revenue_windows
        """
    )

    total_revenue, total_orders = revenue_result.result_rows[0]

    conversion_result = client.query(
        """
        SELECT
            sum(sessions) AS sessions,
            sum(purchased) AS purchases
        FROM conversion_windows
        """
    )

    sessions, purchases = conversion_result.result_rows[0]

    average_order_value = (
        float(total_revenue) / total_orders
        if total_orders > 0
        else 0
    )

    purchase_conversion_rate = (
        purchases / sessions * 100
        if sessions > 0
        else 0
    )

    return {
        "total_revenue": round(float(total_revenue), 2),
        "total_orders": total_orders,
        "average_order_value": round(average_order_value, 2),
        "purchase_conversion_rate": round(
            purchase_conversion_rate,
            2,
        ),
    }

@router.get("/activity")
def get_activity():
    client = get_client()

    result = client.query(
        """
        SELECT
            window_start,
            window_end,
            sessions,
            product_views,
            add_to_carts,
            checkouts,
            orders
        FROM activity_windows
        ORDER BY window_start
        """
    )

    return [
        {
            "window_start": row[0],
            "window_end": row[1],
            "sessions": row[2],
            "product_views": row[3],
            "add_to_carts": row[4],
            "checkouts": row[5],
            "orders": row[6],
        }
        for row in result.result_rows
    ]

@router.get("/conversion")
def get_conversion():
    client = get_client()
    
    result = client.query(
        """
        SELECT
            sum(sessions),
            sum(viewed),
            sum(added_to_cart),
            sum(checked_out),
            sum(purchased)
        FROM conversion_windows
        """
    )

    (
        sessions,
        viewed,
        added_to_cart,
        checked_out,
        purchased,
    ) = result.result_rows[0]

    def percentage(value):
        if sessions == 0:
            return 0

        return round(value / sessions * 100, 2)

    return {
        "sessions": sessions,
        "viewed": viewed,
        "added_to_cart": added_to_cart,
        "checked_out": checked_out,
        "purchased": purchased,
        "conversion_rates": {
            "viewed": percentage(viewed),
            "added_to_cart": percentage(added_to_cart),
            "checked_out": percentage(checked_out),
            "purchased": percentage(purchased),
        },
    }
