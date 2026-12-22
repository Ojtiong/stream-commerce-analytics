import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch

from fastapi.testclient import TestClient


API_DIR = (
    Path(__file__).resolve().parents[1]
    / "analytics-api"
)

sys.path.insert(
    0,
    str(API_DIR),
)

from main import app


client = TestClient(app)


def make_query_result(rows):
    result = MagicMock()
    result.result_rows = rows

    return result


def test_root_endpoint():
    response = client.get("/")

    assert response.status_code == 200

    assert response.json() == {
        "service": "Stream Commerce Analytics API",
        "status": "running",
    }


def test_invalid_revenue_range_returns_400():
    response = client.get(
        "/analytics/revenue?range=banana"
    )

    assert response.status_code == 400

    assert response.json() == {
        "detail": "Invalid revenue range"
    }


@patch("routers.analytics.get_client")
def test_revenue_range_returns_data(
    mock_get_client,
):
    mock_clickhouse = MagicMock()

    mock_clickhouse.query.return_value = (
        make_query_result(
            [
                (
                    "2026-12-22 03:00:00",
                    "2026-12-22 03:00:10",
                    125.50,
                    2,
                )
            ]
        )
    )

    mock_get_client.return_value = mock_clickhouse

    response = client.get(
        "/analytics/revenue?range=5m"
    )

    assert response.status_code == 200

    assert response.json() == [
        {
            "window_start": "2026-12-22 03:00:00",
            "window_end": "2026-12-22 03:00:10",
            "revenue": 125.5,
            "order_count": 2,
        }
    ]

    query = mock_clickhouse.query.call_args[0][0]

    assert "INTERVAL 5 MINUTE" in query


@patch("routers.analytics.get_client")
def test_revenue_all_does_not_use_time_filter(
    mock_get_client,
):
    mock_clickhouse = MagicMock()

    mock_clickhouse.query.return_value = (
        make_query_result([])
    )

    mock_get_client.return_value = mock_clickhouse

    response = client.get(
        "/analytics/revenue?range=all"
    )

    assert response.status_code == 200
    assert response.json() == []

    query = mock_clickhouse.query.call_args[0][0]

    assert "INTERVAL" not in query


@patch("routers.analytics.get_client")
def test_health_reports_live_for_recent_data(
    mock_get_client,
):
    mock_clickhouse = MagicMock()

    latest_window = (
        datetime.now(timezone.utc)
        - timedelta(seconds=5)
    )

    mock_clickhouse.query.side_effect = [
        make_query_result([(1,)]),
        make_query_result(
            [(latest_window,)]
        ),
    ]

    mock_get_client.return_value = mock_clickhouse

    response = client.get(
        "/analytics/health"
    )

    assert response.status_code == 200

    data = response.json()

    assert data["status"] == "healthy"
    assert data["activity"] == "live"
    assert data["latest_window"] is not None
    assert data["age_seconds"] <= 30


@patch("routers.analytics.get_client")
def test_health_reports_idle_for_old_data(
    mock_get_client,
):
    mock_clickhouse = MagicMock()

    latest_window = (
        datetime.now(timezone.utc)
        - timedelta(minutes=5)
    )

    mock_clickhouse.query.side_effect = [
        make_query_result([(1,)]),
        make_query_result(
            [(latest_window,)]
        ),
    ]

    mock_get_client.return_value = mock_clickhouse

    response = client.get(
        "/analytics/health"
    )

    assert response.status_code == 200

    data = response.json()

    assert data["status"] == "healthy"
    assert data["activity"] == "idle"
    assert data["age_seconds"] > 30


@patch("routers.analytics.get_client")
def test_health_reports_idle_when_no_data(
    mock_get_client,
):
    mock_clickhouse = MagicMock()

    empty_timestamp = datetime(
        1970,
        1,
        1,
        tzinfo=timezone.utc,
    )

    mock_clickhouse.query.side_effect = [
        make_query_result([(1,)]),
        make_query_result(
            [(empty_timestamp,)]
        ),
    ]

    mock_get_client.return_value = mock_clickhouse

    response = client.get(
        "/analytics/health"
    )

    assert response.status_code == 200

    assert response.json() == {
        "status": "healthy",
        "activity": "idle",
        "latest_window": None,
        "age_seconds": None,
    }


@patch("routers.analytics.get_client")
def test_health_returns_503_when_clickhouse_fails(
    mock_get_client,
):
    mock_get_client.side_effect = Exception(
        "ClickHouse unavailable"
    )

    response = client.get(
        "/analytics/health"
    )

    assert response.status_code == 503

    assert response.json() == {
        "detail": "Analytics datastore unavailable"
    }