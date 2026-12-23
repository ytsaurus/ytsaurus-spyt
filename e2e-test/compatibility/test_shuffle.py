from pathlib import Path
from random import Random

import pytest

SHUFFLE_JOB = Path(__file__).with_name("jobs") / "shuffle_join.py"
NUM_ROWS = 100_000


def write_shuffled_table(yt_client, path, num_rows, value_for_id):
    schema = [{"name": "id", "type": "int64"}, {"name": "value", "type": "int64"}]
    ids = list(range(1, num_rows + 1))
    Random(4097).shuffle(ids)
    yt_client.create("table", path, attributes={"schema": schema})
    yt_client.write_table(path, ({"id": row_id, "value": value_for_id(row_id)} for row_id in ids))


@pytest.mark.parametrize("push_enabled", ["false", "true"], ids=["pull", "push"])
def test_ytsaurus_shuffle_join(yt_client, yt_tmp_dir, submit_cluster_job, push_enabled):
    first_path = f"{yt_tmp_dir}/first"
    second_path = f"{yt_tmp_dir}/second"
    output_path = f"{yt_tmp_dir}/result"
    write_shuffled_table(yt_client, first_path, NUM_ROWS, lambda row_id: row_id)
    write_shuffled_table(yt_client, second_path, 2 * NUM_ROWS, lambda row_id: row_id**2)

    submit_cluster_job(
        SHUFFLE_JOB,
        [first_path, second_path, output_path],
        num_executors=2,
        spark_conf={
            "spark.shuffle.compress": "false",
            "spark.shuffle.readHostLocalDisk": "false",
            "spark.sql.adaptive.coalescePartitions.enabled": "false",
            "spark.sql.autoBroadcastJoinThreshold": "-1",
            "spark.sql.shuffle.partitions": "9",
            "spark.ytsaurus.shuffle.enabled": "true",
            "spark.ytsaurus.shuffle.push.enabled": push_enabled,
            "spark.ytsaurus.shuffle.replication.factor": "1",
            "spark.ytsaurus.shuffle.write.row.size": "16k",
        },
    )

    rows = sorted(yt_client.read_table(output_path), key=lambda row: row["id"])
    assert len(rows) == 2 * NUM_ROWS
    for row_id, row in enumerate(rows, start=1):
        joined_id = row_id // 2 if row_id % 2 == 0 else None
        assert row == {"id": row_id, "value": row_id**2, "joined_id": joined_id, "joined_value": joined_id}
