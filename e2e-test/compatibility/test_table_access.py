from uuid import uuid4

import pytest
from pyspark.sql import Row, SparkSession
from spyt.client import stop
from spyt.utils import get_spyt_conf_dir

from common.helpers import assert_items_equal
from common.table_access import (
    create_rls_table,
    spark_conf_distributed_disabled,
    spark_conf_distributed_enabled,
    spark_conf_partitioning_disabled,
)


@pytest.fixture(scope="module")
def restricted_user(yt_client):
    user_name = f"spyt-compatibility-{uuid4()}"
    yt_client.create("user", attributes={"name": user_name})
    try:
        token = yt_client.issue_token(user_name)
        try:
            yield user_name, token
        finally:
            yt_client.revoke_token(user_name, token=token)
    finally:
        yt_client.remove(f"//sys/users/{user_name}")


@pytest.fixture(
    params=[
        pytest.param(spark_conf_partitioning_disabled, id="partitioning_disabled"),
        pytest.param(spark_conf_distributed_disabled, id="distributed_disabled"),
        pytest.param(spark_conf_distributed_enabled, id="distributed_enabled"),
    ]
)
def local_session_with_user(yt_proxy, restricted_user, monkeypatch, request):
    user_name, token = restricted_user
    monkeypatch.setenv("SPARK_CONF_DIR", get_spyt_conf_dir())
    spark_conf = {
        "spark.driver.host": "127.0.0.1",
        "spark.driver.port": "0",
        "spark.blockManager.port": "0",
        "spark.hadoop.yt.proxy": yt_proxy,
        "spark.hadoop.yt.token": token,
        "spark.hadoop.yt.user": user_name,
        "spark.ui.enabled": "false",
        "spark.yt.log.enabled": "false",
    }
    spark = SparkSession.builder.master("local[2]").config(map=spark_conf | request.param).getOrCreate()
    try:
        yield user_name, spark
    finally:
        stop(spark)


@pytest.mark.parametrize("optimize_for", ["lookup", "scan"])
def test_rls_success(yt_tmp_dir, yt_client, local_session_with_user, optimize_for):
    user_name, spark = local_session_with_user
    table_path = f"{yt_tmp_dir}/test_table"
    create_rls_table(yt_client, table_path, user_name, optimize_for)

    df = spark.read.yt(table_path)
    assert df.count() == 2
    assert_items_equal(df.collect(), [Row(key=3, value="3"), Row(key=4, value="4")])
