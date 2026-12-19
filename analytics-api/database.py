import clickhouse_connect


def get_client():
    return clickhouse_connect.get_client(
        host="localhost",
        port=8123,
        username="analytics",
        password="analytics",
        database="stream_commerce",
    )