from inspect import signature

import pytest

import spyt.spec as spyt_spec

from spyt.enabler import SpytEnablers
from spyt.spec import (
    CommonComponentConfig, CommonConnectParams, CommonSpecParams, HistoryServerConfig, MasterConfig,
    WorkerConfig, WorkerResources,
    SparkDefaultArguments, build_worker_spec, build_spark_operation_spec, build_spark_connect_server_spec,
    _create_file_and_layer_paths,
)
from spyt.standalone import start_history_server, start_spark_cluster
from spyt.utils import SparkDiscovery, format_memory, parse_bool, parse_memory
from yt.wrapper.common import update
from yt.wrapper.spec_builders import VanillaSpecBuilder

SHUFFLE_ENABLED_CONF = "spark.ytsaurus.shuffle.enabled"
RPC_JOB_PROXY_ENABLED_CONF = "spark.ytsaurus.rpc.job.proxy.enabled"


@pytest.mark.parametrize("squashfs_args, expected_squashfs", [((), False), ((True,), True)])
def test_enablers_preserve_legacy_positional_arguments(squashfs_args, expected_squashfs):
    enablers = SpytEnablers(False, True, False, True, False, True, False, True, *squashfs_args)
    assert enablers.enable_task_proxy is True
    assert enablers.enable_squashfs is expected_squashfs


def test_enablers_accept_legacy_tcp_proxy_keyword():
    enablers = SpytEnablers(enable_tcp_proxy=True)
    assert enablers.enable_task_proxy is None
    assert enablers.enable_squashfs is False


@pytest.mark.parametrize("launcher, preceding_args", [(start_history_server, 20), (start_spark_cluster, 54)])
def test_launchers_preserve_legacy_positional_arguments(launcher, preceding_args):
    args = signature(launcher).bind(*([None] * preceding_args), 31000, 25, True).arguments
    assert args["tcp_proxy_range_start"] == 31000
    assert args["tcp_proxy_range_size"] == 25
    assert args["enable_stderr_table"] is True


def test_parse_memory():
    assert parse_memory(128) == 128
    assert parse_memory("128") == 128
    assert parse_memory("256") == 256
    assert parse_memory("256b") == 256
    assert parse_memory("256B") == 256
    assert parse_memory("128k") == 128 * 1024
    assert parse_memory("256k") == 256 * 1024
    assert parse_memory("256K") == 256 * 1024
    assert parse_memory("128kb") == 128 * 1024
    assert parse_memory("256kb") == 256 * 1024
    assert parse_memory("256Kb") == 256 * 1024
    assert parse_memory("256KB") == 256 * 1024
    assert parse_memory("256m") == 256 * 1024 * 1024
    assert parse_memory("256M") == 256 * 1024 * 1024
    assert parse_memory("256mb") == 256 * 1024 * 1024
    assert parse_memory("256Mb") == 256 * 1024 * 1024
    assert parse_memory("256MB") == 256 * 1024 * 1024
    assert parse_memory("256g") == 256 * 1024 * 1024 * 1024
    assert parse_memory("256G") == 256 * 1024 * 1024 * 1024
    assert parse_memory("256gb") == 256 * 1024 * 1024 * 1024
    assert parse_memory("256Gb") == 256 * 1024 * 1024 * 1024
    assert parse_memory("256GB") == 256 * 1024 * 1024 * 1024


def test_parse_bool():
    assert parse_bool(None) is False
    assert parse_bool("true") is True
    assert parse_bool("True") is True
    assert parse_bool("TRUE") is True
    assert parse_bool("false") is False
    assert parse_bool("False") is False
    assert parse_bool("") is False
    assert parse_bool("yes") is False


def test_format_memory():
    assert format_memory(128) == "128B"
    assert format_memory(256) == "256B"
    assert format_memory(256 * 1024) == "256K"
    assert format_memory(128 * 1024) == "128K"
    assert format_memory(256 * 1024 * 1024) == "256M"
    assert format_memory(256 * 1024 * 1024 * 1024) == "256G"


def _build_configs(enable_tmpfs=False, alias = None, enablers = None, tvm_secret = None):
    enablers = enablers or SpytEnablers(enable_profiling=False)
    discovery = SparkDiscovery("//home/cluster")
    common_config = CommonComponentConfig(operation_alias=alias, container_home="./spark",
                                          enable_tmpfs=enable_tmpfs, enablers=enablers, rpc_job_proxy_thread_pool_size=6,
                                          spark_discovery=discovery, enable_ytsaurus_shuffle=True,
                                          tvm_secret=tvm_secret)
    common_params = CommonSpecParams(
        spark_distributive="spark-3.3.0-bin-hadoop3.tgz", scala_version="2.12", java_home="/opt/jdk",
        extra_java_opts=["-Dtest=true"], environment={"TEST_ENV": "True"}, spark_conf={"spark.yt.option": "2024"},
        task_spec={"file_paths": ["//home/job.jar"]}, config=common_config)
    resources = WorkerResources(cores=2, memory="8Gb", num=4, cores_overhead=1, timeout="1m", memory_overhead="1Gb")
    worker_config = WorkerConfig(
        tmpfs_limit="1G", res=resources, worker_port=27072, driver_op_discovery_script=None, extra_metrics_enabled=True,
        autoscaler_enabled=False, worker_log_transfer=False, worker_log_json_mode=False,
        worker_log_update_interval="5m", worker_log_table_ttl="5d", worker_disk_name="default", worker_gpu_limit=1,
        cuda_toolkit_version="11.0")
    return common_params, worker_config, common_config


def _build_worker_spec(enable_tmpfs=False):
    common_params, worker_config, _ = _build_configs(enable_tmpfs)
    builder = VanillaSpecBuilder()
    build_worker_spec(builder, "workers", common_params, worker_config)
    return builder.build()


def _init_config():
    init_config = {
        "spark_conf":{},
        "operation_spec":{},
        "file_paths":[],
        "cluster_version":"2.999",
        "environment":{},
        "squashfs_layer_paths":[],
        "layer_paths":[]
    }
    dynamic_config = SparkDefaultArguments.get_params()
    return update(init_config, dynamic_config)


@pytest.mark.parametrize("extra_files", [["//home/plugin/a.jar", "//home/plugin/b.jar"], [], None])
def test_extra_file_paths(extra_files):
    config = _init_config()
    config["file_paths"] = ["//home/spark/base.zip"]
    options = {} if extra_files is None else {"extra_file_paths": extra_files}
    common_config = CommonComponentConfig(**options)
    path_options = {} if extra_files is None else {"extra_file_paths": common_config.extra_file_paths}

    file_paths, _ = _create_file_and_layer_paths(config, False, ["//home/spark/spark.tgz"], **path_options)

    assert file_paths == ["//home/spark/base.zip", "//home/spark/spark.tgz", *(extra_files or [])]


def _build_operation_spec(yt_client, alias = None, enablers = None, tvm_secret = None, config_patch = None):
    init_config = _init_config()
    init_config = update(init_config, config_patch)

    _, worker_config, common_config = _build_configs(enable_tmpfs=False, alias=alias, enablers=enablers,
                                                     tvm_secret=tvm_secret)

    builder = build_spark_operation_spec(config=init_config, client=yt_client, job_types=['worker'],
                                      common_config=common_config, worker_config=worker_config)
    return builder.build()


def test_worker_spec_builder():
    spec = _build_worker_spec()
    expected_command = \
        './setup-spyt-env.sh --spark-home ./spark --spark-distributive spark-3.3.0-bin-hadoop3.tgz && ' \
        '/opt/jdk/bin/java -Xmx2g ' \
        '-cp $HOME/./spark/spyt-package/conf/:$HOME/./spark/spyt-package/jars/scala-2.12/*:' \
        '$HOME/./spark/spyt-package/jars/common/*:$HOME/./spark/spark/jars/* ' \
        '-Dtest=true -Dspark.yt.option=2024 -Dspark.workerLog.tablePath=yt:///home/cluster/logs/worker_log ' \
        '-Dspark.ui.prometheus.enabled=true -Dspark.worker.resource.gpu.amount=1 ' \
        '-Dspark.worker.resource.gpu.discoveryScript=$HOME/./spark/spyt-package/bin/getGpusResources.sh ' \
        'tech.ytsaurus.spark.launcher.WorkerLauncher --cores 2 --memory 8Gb --wait-master-timeout 1m ' \
        '--wlog-service-enabled False --wlog-enable-json False --wlog-update-interval 5m --wlog-table-ttl 5d '
    expected_spec = {
        'tasks': {
            'workers': {
                'job_count': 4,
                'command': expected_command,
                'memory_limit': 9 * 1024 * 1024 * 1024,
                'cpu_limit': 3,
                'file_paths': ['//home/job.jar'],
                'environment': {
                    'TEST_ENV': 'True',
                    'SPARK_WORKER_PORT': '27072',
                    'SPARK_YT_CLUSTER_CONF_PATH': '//home/cluster/discovery/conf',
                    'SPARK_LOCAL_DIRS': '.'},
                'rpc_proxy_worker_thread_pool_size': 6,
                'cuda_toolkit_version': '11.0',
                'enable_shuffle_service_in_job_proxy': True,
                'gpu_limit': 1
            }
        }
    }

    assert update(spec, expected_spec) == spec, f"{update(spec, expected_spec)} != {spec}"


def test_worker_spec_builder_enable_tmpfs():
    spec = _build_worker_spec(enable_tmpfs=True)
    expected_command = \
        './setup-spyt-env.sh --spark-home ./spark --spark-distributive spark-3.3.0-bin-hadoop3.tgz && ' \
        '/opt/jdk/bin/java -Xmx2g ' \
        '-cp $HOME/./spark/spyt-package/conf/:$HOME/./spark/spyt-package/jars/scala-2.12/*:' \
        '$HOME/./spark/spyt-package/jars/common/*:$HOME/./spark/spark/jars/* ' \
        '-Dtest=true -Dspark.yt.option=2024 -Dspark.workerLog.tablePath=yt:///home/cluster/logs/worker_log ' \
        '-Dspark.ui.prometheus.enabled=true -Dspark.worker.resource.gpu.amount=1 ' \
        '-Dspark.worker.resource.gpu.discoveryScript=$HOME/./spark/spyt-package/bin/getGpusResources.sh ' \
        'tech.ytsaurus.spark.launcher.WorkerLauncher --cores 2 --memory 8Gb --wait-master-timeout 1m ' \
        '--wlog-service-enabled False --wlog-enable-json False --wlog-update-interval 5m --wlog-table-ttl 5d '
    expected_spec = {
        'tasks': {
            'workers': {
                'job_count': 4,
                'command': expected_command,
                'memory_limit': 10 * 1024 * 1024 * 1024,
                'tmpfs_size': 1024 * 1024 * 1024,
                'cpu_limit': 3,
                'file_paths': ['//home/job.jar'],
                'environment': {
                    'TEST_ENV': 'True',
                    'SPARK_WORKER_PORT': '27072',
                    'SPARK_YT_CLUSTER_CONF_PATH': '//home/cluster/discovery/conf',
                    'SPARK_LOCAL_DIRS': './tmpfs'},
                'rpc_proxy_worker_thread_pool_size': 6,
                'cuda_toolkit_version': '11.0',
                'enable_shuffle_service_in_job_proxy': True,
                'gpu_limit': 1
            }
        }
    }

    assert update(spec, expected_spec) == spec, f"{update(spec, expected_spec)} != {spec}"


def test_yt_metrics_annotations(yt_client):
    spec = _build_operation_spec(yt_client)
    actual_section = spec['annotations']
    expected_section = {
        "is_spark": True,
        "solomon_resolver_ports": [
            27100,
            27101
        ],
        "solomon_resolver_tag": "spark"
    }

    assert update(actual_section, expected_section) == actual_section, \
        f"{update(actual_section, expected_section)} != {actual_section}"


def test_secure_vault_keeps_custom_keys_with_logs_export(yt_client):
    enablers = SpytEnablers(enable_profiling=False, enable_monium_logs_export=True)
    secret = "test-secret"
    config_patch = {
        "spark_conf": {"spark.ytsaurus.monium.project": "test-project", "spark.ytsaurus.monium.tvm.clientId": 12345},
        "operation_spec": {"secure_vault": {"key1": "secret1", "key2": "secret2"}},
    }
    spec = _build_operation_spec(yt_client, enablers=enablers, tvm_secret=secret, config_patch=config_patch)

    vault = spec["secure_vault"]
    assert vault["key1"] == "secret1"
    assert vault["key2"] == "secret2"
    assert vault["tvm_logs"] == secret
    assert secret not in str(spec["tasks"])
    env = spec["tasks"]["workers"]["environment"]
    assert env["SPYT_MONIUM_PROJECT"] == "test-project"
    assert env["SPYT_MONIUM_TVM_CLIENT_ID"] == "12345"
    assert env["ENABLE_MONIUM_LOGS_EXPORT"] == "true"


def test_spark_operation_spec_builder(yt_client):
    spec = _build_operation_spec(yt_client, "*test_alias")
    actual_operation_title = spec["title"]
    actual_operation_alias = spec["alias"]

    assert actual_operation_alias == "*test_alias"
    assert actual_operation_title == "_root"


@pytest.fixture
def mock_spec_cluster(monkeypatch):
    monkeypatch.setattr(spyt_spec, "get_spark_distributive",
                        lambda *args, **kwargs: ("spark.tgz", ["//home/spark/spark.tgz"]))
    monkeypatch.setattr(spyt_spec, "get_user_name", lambda **kwargs: "user")
    monkeypatch.setattr(spyt_spec, "get_token", lambda **kwargs: "token")
    monkeypatch.setattr(spyt_spec, "call_get_proxy_address_url", lambda **kwargs: "proxy.example.org")
    monkeypatch.setattr(spyt_spec, "get_scala_version", lambda: "2.13")


def test_standalone_monium_requires_tvm_client_id(mock_spec_cluster):
    enablers = SpytEnablers(enable_monium_logs_export=True)
    with pytest.raises(ValueError) as error:
        _build_operation_spec(None, enablers=enablers, tvm_secret="secret")
    assert "spark.ytsaurus.monium.tvm.clientId" in str(error.value)


def test_standalone_missing_tvm_secret_keeps_metrics(mock_spec_cluster):
    enablers = SpytEnablers(enable_monium_logs_export=True, enable_yt_metrics=True)
    patch = {"spark_conf": {"spark.ytsaurus.monium.tvm.clientId": "12345"}}
    spec = _build_operation_spec(None, enablers=enablers, config_patch=patch)
    env = spec["tasks"]["workers"]["environment"]
    assert "ENABLE_MONIUM_LOGS_EXPORT" not in env
    assert env["SPARK_YT_METRICS_ENABLED"] == "true"
    assert "YT_AGENT_STATUS_PORT" in env


def test_standalone_docker_auth_in_secure_vault(mock_spec_cluster):
    docker_auth = {"username": "registry-user", "password": "registry-password"}
    config_patch = {"operation_spec": {"secure_vault": {"docker_auth": docker_auth}}}
    enablers = SpytEnablers(enable_profiling=False, enable_yt_metrics=False)
    spec = _build_operation_spec(None, enablers=enablers, config_patch=config_patch)

    assert spec["secure_vault"] == {"YT_USER": "user", "YT_TOKEN": "token", "docker_auth": docker_auth}
    assert "docker_auth" not in spec["tasks"]["workers"]


@pytest.mark.parametrize("base_url", [None, "https://proxy.example.org/tasks/alias/my_operation"])
def test_standalone_history_task_proxy_configuration(mock_spec_cluster, base_url):
    enablers = SpytEnablers(enable_profiling=False, enable_yt_metrics=False, enable_task_proxy=True)
    _, _, common_config = _build_configs(enablers=enablers)
    common_config.task_proxy_base_url = base_url
    builder = build_spark_operation_spec(
        config=_init_config(), client=None, job_types=["history"], common_config=common_config,
        hs_config=HistoryServerConfig(),
    )

    spec = builder.build()
    assert spec["annotations"]["is_spark"] is True
    history = spec["tasks"]["history"]
    environment = history["environment"]
    if base_url is None:
        assert "SPYT_TASK_PROXY_BASE_DOMAIN" not in environment
        assert "spark.ui.proxyBase" not in history["command"]
    else:
        assert environment["SPYT_TASK_PROXY_BASE_DOMAIN"] == "proxy.example.org"
        assert "spark.ui.proxyBase=/tasks/alias/my_operation/history/ui" in history["command"]


@pytest.mark.parametrize("docker_image", [None, "registry.example.org/spark:custom"])
def test_standalone_task_specs_docker_image(mock_spec_cluster, monkeypatch, docker_image):
    monkeypatch.setenv("SPYT_DOCKER_AUTH", '{username="registry-user";password="registry-password"}')
    enablers = SpytEnablers(enable_profiling=False, enable_yt_metrics=False, enable_squashfs=False)
    _, worker_config, common_config = _build_configs(enable_tmpfs=False, enablers=enablers)
    common_config.docker_image = docker_image
    builder = build_spark_operation_spec(
        config=_init_config(), client=None, job_types=["master", "history", "worker", "driver"],
        common_config=common_config, master_config=MasterConfig(),
        worker_config=worker_config, hs_config=HistoryServerConfig(),
    )

    spec = builder.build()
    if docker_image is None:
        assert "docker_auth" not in spec["secure_vault"]
    else:
        assert spec["secure_vault"]["docker_auth"] == {
            "username": "registry-user", "password": "registry-password",
        }

    tasks = spec["tasks"]
    assert set(tasks) == {"master", "history", "workers", "drivers"}
    for task in tasks.values():
        if docker_image is None:
            assert "docker_image" not in task
        else:
            assert task["docker_image"] == docker_image


def _build_connect_server_spec(yt_client, pool=None, alias=None,
                               title="Spark connect driver test", spark_conf=None,
                               fail_on_job_restart=False, docker_image=None, settings_hash=None):
    enablers = SpytEnablers(enable_profiling=False)
    params = CommonConnectParams(spark_conf=spark_conf or {})
    builder = build_spark_connect_server_spec(
        client=yt_client, config=_init_config(), enablers=enablers, java_home="/opt/jdk", prefer_ipv6=False,
        pool=pool, alias=alias, title=title, extra_files=[], params=params,
        settings_hash=settings_hash, fail_on_job_restart=fail_on_job_restart, docker_image=docker_image)
    return builder.build()


@pytest.mark.parametrize("settings_hash", [None, "test-hash"])
def test_connect_server_spec_annotations(mock_spec_cluster, settings_hash):
    annotations = _build_connect_server_spec(None, settings_hash=settings_hash)["annotations"]
    assert annotations["is_spark"] is True
    assert annotations.get("settings_hash") == settings_hash


@pytest.mark.parametrize("docker_image", [None, "registry.example.org/spark:custom"])
def test_connect_server_task_spec_docker_image(mock_spec_cluster, docker_image):
    task = _build_connect_server_spec(None, docker_image=docker_image)["tasks"]["driver"]

    if docker_image is None:
        assert "docker_image" not in task
    else:
        assert task["docker_image"] == docker_image


@pytest.mark.parametrize("rpc_job_proxy_conf", [{},
                                                {RPC_JOB_PROXY_ENABLED_CONF: "false"},
                                                {RPC_JOB_PROXY_ENABLED_CONF: "true"}])
def test_connect_server_spec_rpc_job_proxy(yt_client, rpc_job_proxy_conf):
    expected_value = rpc_job_proxy_conf.get(RPC_JOB_PROXY_ENABLED_CONF) != "false"
    driver_task = _build_connect_server_spec(yt_client, spark_conf=rpc_job_proxy_conf)["tasks"]["driver"]

    assert driver_task["environment"]["SPARK_YT_RPC_JOB_PROXY_ENABLED"] == str(expected_value)
    assert driver_task["enable_rpc_proxy_in_job_proxy"] is expected_value


@pytest.mark.parametrize("shuffle_conf", [{}, {SHUFFLE_ENABLED_CONF: "false"}])
def test_connect_server_spec_shuffle_service_disabled(yt_client, shuffle_conf):
    driver_task = _build_connect_server_spec(yt_client, spark_conf=shuffle_conf)["tasks"]["driver"]

    assert "enable_shuffle_service_in_job_proxy" not in driver_task


def test_connect_server_spec_shuffle_service_enabled(yt_client):
    spark_conf = {SHUFFLE_ENABLED_CONF: "true"}
    driver_task = _build_connect_server_spec(yt_client, spark_conf=spark_conf)["tasks"]["driver"]

    assert driver_task["enable_shuffle_service_in_job_proxy"] is True


@pytest.mark.parametrize("key,env_name,value", [
    ("spark.ytsaurus.monium.project", "SPYT_MONIUM_PROJECT", "test-project"),
    ("spark.ytsaurus.monium.tvm.clientId", "SPYT_MONIUM_TVM_CLIENT_ID", 12345),
    ("spark.ytsaurus.metrics.pull.port", "YT_METRICS_PULL_PORT", "31000"),
    ("spark.ytsaurus.metrics.agent.pull.port", "YT_AGENT_STATUS_PORT", 31001),
])
def test_connect_server_monium_settings(mock_spec_cluster, key, env_name, value):
    spec = _build_connect_server_spec(None, spark_conf={key: value})
    driver = spec["tasks"]["driver"]
    env = driver["environment"]

    assert env[env_name] == str(value)
    assert "ENABLE_MONIUM_LOGS_EXPORT" not in env
    assert f"--conf {key}={value}" in driver["command"]
    assert spec["annotations"]["solomon_resolver_ports"] == [
        int(env["YT_METRICS_PULL_PORT"]), int(env["YT_AGENT_STATUS_PORT"]),
    ]


def test_connect_server_spec_pool(yt_client):
    spec = _build_connect_server_spec(yt_client, pool="test_pool", alias="*connect_alias", title="Test connect server")

    assert spec["pool"] == "test_pool"
    assert spec["alias"] == "*connect_alias"
    assert spec["title"] == "Test connect server"
    assert "--queue test_pool" in spec["tasks"]["driver"]["command"]


def test_connect_server_spec_without_pool(yt_client):
    spec = _build_connect_server_spec(yt_client)

    assert "pool" not in spec
    assert "alias" not in spec


@pytest.mark.parametrize("fail_on_job_restart", [False, True])
def test_connect_server_spec_fail_on_job_restart(yt_client, fail_on_job_restart):
    spec = _build_connect_server_spec(yt_client, fail_on_job_restart=fail_on_job_restart)

    assert spec["fail_on_job_restart"] is fail_on_job_restart
