from pathlib import Path

import pytest

from common.helpers import assert_items_equal

JOBS_DIR = Path(__file__).resolve().parents[1] / "tests" / "jobs"


@pytest.fixture(params=["direct", "inner"])
def job_submitter(request):
    if request.param == "inner":
        return request.getfixturevalue("submit_inner_cluster_job")
    return request.getfixturevalue("submit_cluster_job")


@pytest.mark.parametrize(
    ("script", "dependency"),
    [("spark_id.py", None), ("spark_job_with_dependencies.py", "dependencies.py")],
    ids=["table-copy", "python-dependency"],
)
def test_cluster_job(yt_client, yt_tmp_dir, job_submitter, script, dependency):
    table_in = f"{yt_tmp_dir}/input"
    table_out = f"{yt_tmp_dir}/output"
    yt_client.create("table", table_in, attributes={"schema": [{"name": "num", "type": "int64"}]})
    rows = [{"num": i} for i in range(3)]
    yt_client.write_table(table_in, rows)

    py_files = []
    expected = rows
    if dependency:
        py_files = [JOBS_DIR / dependency]
        expected = [{"key": f"Reminder count for {row['num']}"} for row in rows]

    job_submitter(JOBS_DIR / script, [table_in, table_out], py_files=py_files)
    assert_items_equal(yt_client.read_table(table_out), expected)
