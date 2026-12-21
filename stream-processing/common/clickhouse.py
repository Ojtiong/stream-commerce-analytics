import json
from urllib import request
from urllib.parse import quote

from common.config import (
    CLICKHOUSE_DATABASE,
    CLICKHOUSE_HOST,
    CLICKHOUSE_PASSWORD,
    CLICKHOUSE_PORT,
    CLICKHOUSE_USER,
)


def insert_json_each_row(table, row):
    query = (
        f"INSERT INTO {CLICKHOUSE_DATABASE}.{table} "
        "FORMAT JSONEachRow"
    )

    url = (
        f"http://{CLICKHOUSE_HOST}:{CLICKHOUSE_PORT}/"
        f"?user={CLICKHOUSE_USER}"
        f"&password={CLICKHOUSE_PASSWORD}"
        f"&query={quote(query)}"
    )

    data = (
        json.dumps(row) + "\n"
    ).encode("utf-8")

    req = request.Request(
        url,
        data=data,
        method="POST",
    )

    with request.urlopen(
        req,
        timeout=5,
    ) as response:
        if response.status != 200:
            raise RuntimeError(
                "ClickHouse insert failed: "
                f"{response.status}"
            )