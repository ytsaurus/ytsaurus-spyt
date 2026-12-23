import os


def test_spyt_query_tracker(yt_client, yt_proxy, yt_tmp_dir):
    table_path = f"{yt_tmp_dir}/sample"
    schema = [
        {"name": "id", "type": "int64"},
        {"name": "name", "type": "string"},
        {"name": "score", "type": "double"},
        {"name": "active", "type": "boolean"},
    ]
    rows = [
        {"id": 1, "name": "alpha", "score": 1.5, "active": True},
        {"id": 2, "name": "beta", "score": 2.25, "active": False},
        {"id": 3, "name": "gamma", "score": -0.5, "active": True},
    ]
    yt_client.create("table", table_path, attributes={"schema": schema})
    yt_client.write_table(table_path, rows)

    settings = {
        "cluster": os.environ.get("SPYT_QT_CLUSTER") or yt_client.get("//sys/@cluster_name"),
        "proxy": os.environ.get("SPYT_QT_PROXY") or yt_proxy,
        "executor_cores": 1,
        "executor_memory": "1G",
        "num_executors": 1,
        "driver_reuse": False,
    }
    query = yt_client.run_query("spyt", f"SELECT * FROM yt.`{table_path}` ORDER BY id", settings=settings, sync=False)
    # Query Tracker accepts the wait timeout in milliseconds.
    query.wait(timeout=180_000)

    assert query.get_meta(attributes=["result_count"])["result_count"] == 1
    assert list(query.get_result().read_rows()) == rows
