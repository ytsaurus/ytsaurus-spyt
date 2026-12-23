import os
from uuid import uuid4

import pytest
from spyt.direct_submit import direct_submit
from spyt.submit import SubmissionStatus
from yt.wrapper import Operation, YtClient

from common.cluster import SpytCluster
from common.helpers import upload_file


@pytest.fixture(scope="session")
def yt_proxy():
    proxy = os.environ.get("YT_PROXY")
    if not proxy:
        pytest.fail("Set YT_PROXY to the internal YTsaurus HTTP proxy address.", pytrace=False)
    return proxy


@pytest.fixture(scope="session")
def yt_client(yt_proxy):
    token = os.environ.get("YT_TOKEN")
    if not token:
        pytest.fail("Set YT_TOKEN to a YTsaurus access token.", pytrace=False)
    return YtClient(proxy=yt_proxy, token=token)


@pytest.fixture
def yt_tmp_dir(yt_client):
    path = f"//tmp/spyt-compatibility-{uuid4()}"
    yt_client.create("map_node", path)
    try:
        yield path
    finally:
        yt_client.remove(path, recursive=True, force=True)


@pytest.fixture
def spark_job_conf(yt_proxy):
    return {
        "spark.driver.cores": "1",
        "spark.driver.memory": "768m",
        "spark.executor.cores": "1",
        "spark.executor.memory": "768m",
        "spark.hadoop.yt.proxy": yt_proxy,
        "spark.pyspark.python": "python3.12",
    }


@pytest.fixture
def spyt_docker_image():
    return os.environ.get("SPYT_DOCKER_IMAGE") or None


@pytest.fixture
def submit_cluster_job(yt_client, yt_proxy, spark_job_conf, spyt_docker_image):
    if spyt_docker_image:
        spark_job_conf["spark.ytsaurus.docker.image"] = spyt_docker_image

    def submit(script, job_args, *, spark_conf=None, py_files=(), num_executors=1):
        spark_base_args = ["--py-files", ",".join(map(str, py_files))] if py_files else []
        operation_id = direct_submit(
            yt_proxy,
            num_executors=num_executors,
            main_file=str(script),
            job_args=job_args,
            spark_base_args=spark_base_args,
            spark_conf=spark_job_conf | (spark_conf or {}),
        )
        # The YTsaurus client takes operation timeouts in milliseconds.
        Operation(operation_id, client=yt_client).wait(timeout=180_000)

    return submit


@pytest.fixture
def submit_inner_cluster_job(yt_client, yt_proxy, yt_tmp_dir, spark_job_conf, spyt_docker_image):
    with SpytCluster(
        proxy=yt_proxy,
        discovery_path=f"{yt_tmp_dir}/spark",
        user=yt_client.get_current_user()["user"],
        token=os.environ["YT_TOKEN"],
        client=yt_client,
        cluster_java_home=os.environ.get("SPYT_CLUSTER_JAVA_HOME") or "/opt/jdk17",
        docker_image=spyt_docker_image,
    ) as cluster:

        def submit(script, job_args, *, py_files=()):
            for resource in (script, *py_files):
                upload_file(yt_client, resource, f"{yt_tmp_dir}/{resource.name}")
            status = cluster.submit_cluster_job(
                f"{yt_tmp_dir}/{script.name}",
                args=job_args,
                py_files=[f"{yt_tmp_dir}/{resource.name}" for resource in py_files],
                conf=spark_job_conf | {"spark.cores.max": "1"},
            )
            assert status is SubmissionStatus.FINISHED, f"SPYT inner cluster job finished with status {status}"

        yield submit
