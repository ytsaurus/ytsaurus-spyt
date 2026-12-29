import spyt.conf as spyt_conf
import spyt.connect as spyt_connect
import spyt.spec as spyt_spec
from spyt.connect import start_connect_server, start_connect_server_inner_cluster, \
    list_active_connect_servers_inner_cluster, wait_for_spark_connect_endpoint
from spyt.enabler import SpytEnablers

from common.helpers import assert_items_equal, assert_sequences_equal, wait_for_operation
from contextlib import ExitStack
from copy import deepcopy
from functools import reduce
from itertools import chain
from types import SimpleNamespace
import os
import re
import shlex
import subprocess
import time
import pytest
from pyspark.errors import IllegalArgumentException
from pyspark.sql import SparkSession
import pyspark.sql.connect.functions as f
from pyspark.sql.types import IntegerType, Row, StringType, StructType
from pyspark.sql.udtf import AnalyzeResult
from spyt.types import UInt64Type
from yt.wrapper import TablePath, VanillaSpecBuilder
import yt.yson as yt_yson
from utils import (
    KEY_PARTITIONING_SORTED_TABLES_CONF,
    PLAN_OPTIMIZATION_CONF,
    YSON_AS_VARIANT_CONF,
    YT_DISTRIBUTED_READING_CONF,
    YT_PARTITIONING_CONF,
    upload_file,
)


@pytest.fixture
def connect_server_spec_client(yt_client, monkeypatch):
    def read_version_config(path, client):
        version = str(path).split("/")[-2]
        return {
            "spark_conf": {},
            "environment": {},
            "layer_paths": [],
            "squashfs_layer_paths": [],
            "default_cluster_java_home": "/opt/jdk",
            "spark_yt_base_path": f"//home/spark/spyt/releases/{version}",
            "file_paths": [f"//home/spark/spyt/releases/{version}/spyt-package.zip"],
            "enablers": {"enable_squashfs": True},
        }

    monkeypatch.setattr(spyt_connect, "read_global_conf", lambda client: {})
    monkeypatch.setattr(spyt_conf, "get", read_version_config)
    monkeypatch.setattr(
        spyt_conf, "yt_list",
        lambda path, client: ["spark.tgz", "spark.squashfs", "extra.jar"],
    )
    monkeypatch.setattr(spyt_connect, "get_user_name", lambda client: "test-user")
    monkeypatch.setattr(spyt_spec, "get_user_name", lambda client: "test-user")
    monkeypatch.setattr(yt_client, "exists", lambda path: False)
    monkeypatch.setattr(
        spyt_connect, "run_operation", lambda builder, sync, client: builder.build(),
    )
    return yt_client


@pytest.mark.parametrize("proxy_installed,ui_enabled,enable_task_proxy,alias", [
    (True, True, True, None),
    (True, True, True, "*connect_alias"),
    (False, True, True, None),
    (True, False, True, None),
    (True, True, False, None),
])
def test_connect_server_task_proxy(connect_server_spec_client, monkeypatch, proxy_installed,
                                   ui_enabled, enable_task_proxy, alias):
    client = connect_server_spec_client
    config_path = "//sys/task_proxies/config"
    monkeypatch.setattr(client, "exists", {config_path: proxy_installed}.__getitem__)
    monkeypatch.setattr(client, "get", {config_path: {"base_domain": "proxy.example.test"}}.__getitem__)
    spark_conf = {"spark.ui.enabled": str(ui_enabled).lower()}

    spec = start_connect_server(
        client, operation_alias=alias, spark_conf=spark_conf, enable_task_proxy=enable_task_proxy,
    )
    task = spec["tasks"]["driver"]

    assert spec["annotations"]["is_spark"] is True
    if not (proxy_installed and ui_enabled and enable_task_proxy):
        assert "task_proxy" not in spec["annotations"]
        assert "spark.ytsaurus.driver.taskProxy.baseDomain" not in task["command"]
        return

    assert spec["annotations"]["task_proxy"] == {
        "enabled": True,
        "tasks_info": {"driver": {"ui": {"protocol": "http", "port_index": 0}}},
    }
    assert task["port_count"] == 1
    assert "spark.ytsaurus.driver.taskProxy.baseDomain=proxy.example.test" in task["command"]
    assert 'spark.ui.port=$YT_PORT_0' in task["command"]
    operation_route = "alias/connect_alias" if alias else 'id/"$YT_OPERATION_ID"'
    assert f"spark.ui.proxyBase=/tasks/{operation_route}/driver/ui" in task["command"]
    if alias:
        assert f"spark.ytsaurus.driver.operation.alias={alias}" in shlex.split(task["command"])


@pytest.mark.parametrize("spyt_override", [{}, {"spyt_version": None}, {"spyt_version": "2.11.0"}])
@pytest.mark.parametrize("spark_override", [{}, {"spark_version": None}, {"spark_version": "4.1.2"}])
@pytest.mark.parametrize("enable_squashfs", [False, True])
def test_connect_server_spec_versions(
    connect_server_spec_client, spyt_override, spark_override, enable_squashfs,
):
    spec = spyt_connect.start_connect_server(
        connect_server_spec_client,
        spark_conf={"spark.ytsaurus.squashfs.enabled": str(enable_squashfs)},
        **spyt_override, **spark_override,
    )
    spyt_version = spyt_override.get("spyt_version") or spyt_connect.default_spyt_version
    spark_version = spark_override.get("spark_version") or spyt_connect.default_spark_version
    spark_root = str(spyt_conf.DISTRIB_BASE_PATH.join(spark_version.replace(".", "/")))
    spyt_root = f"//home/spark/spyt/releases/{spyt_version}"
    driver = spec["tasks"]["driver"]

    if enable_squashfs:
        assert driver["layer_paths"] == [
            f"{spyt_root}/spyt-package.squashfs", f"{spark_root}/spark.squashfs",
        ]
        assert driver["file_paths"] == []
        assert "--use-squashfs" in driver["command"]
        assert driver["environment"]["SPYT_HOME"] == "/usr/lib/spyt"
    else:
        assert driver["file_paths"] == [
            f"{spyt_root}/spyt-package.zip", f"{spark_root}/spark.tgz",
            f"{spark_root}/extra.jar",
        ]
        assert "--spark-distributive spark.tgz" in driver["command"]


@pytest.mark.parametrize("docker_image", [None, "registry.example.org/spark:custom"])
def test_connect_server_spec_executor_docker_image(connect_server_spec_client, docker_image):
    key = "spark.ytsaurus.docker.image"
    executor_image = "registry.example.org/spark:executor"
    spark_conf = {key: executor_image}
    spec = start_connect_server(
        connect_server_spec_client, docker_image=docker_image, spark_conf=spark_conf,
    )

    driver_task = spec["tasks"]["driver"]
    assert driver_task.get("docker_image") == docker_image
    command = shlex.split(driver_task["command"])
    assert [arg for arg in command if arg.startswith(f"{key}=")] == [
        f"{key}={docker_image or executor_image}",
    ]
    assert spark_conf == {key: executor_image}


def test_connect_server_secure_vault_token(connect_server_spec_client, monkeypatch):
    monkeypatch.setattr(spyt_spec, "get_token", lambda client: "test-token")
    docker_auth = {"username": "registry-user", "password": "registry-password"}
    default = start_connect_server(connect_server_spec_client, docker_auth=docker_auth)
    spec = start_connect_server(connect_server_spec_client, docker_auth=docker_auth, issue_temporary_token=False)

    assert default["issue_temporary_token"]
    assert default["temporary_token_environment_variable_name"] == "YT_TOKEN"
    assert default["secure_vault"] == {"docker_auth": docker_auth}
    assert not spec["issue_temporary_token"]
    assert "temporary_token_environment_variable_name" not in spec
    assert spec["secure_vault"] == {"YT_TOKEN": "test-token", "docker_auth": docker_auth}
    assert spec["annotations"]["settings_hash"] != default["annotations"]["settings_hash"]


@pytest.fixture
def monium_connect_client(connect_server_spec_client, monkeypatch):
    monkeypatch.setattr(spyt_connect, "read_global_conf", lambda client: {
        "enablers": {SpytEnablers.YT_LOGS_KEY: True, SpytEnablers.YT_METRICS_KEY: True},
    })
    return connect_server_spec_client


def test_connect_server_monium_logs(monium_connect_client):
    spark_conf = {
        SpytEnablers.YT_LOGS_KEY: "true",
        SpytEnablers.YT_METRICS_KEY: "false",
        "spark.ytsaurus.monium.tvm.clientId": 12345,
    }
    secret = "test-tvm-secret"
    spec = start_connect_server(monium_connect_client, spark_conf=spark_conf, tvm_secret=secret)

    assert spec["secure_vault"] == {"tvm_logs": secret}
    assert secret not in str(spec["tasks"])
    env = spec["tasks"]["driver"]["environment"]
    assert env["ENABLE_MONIUM_LOGS_EXPORT"] == "true"
    assert env["YT_APPENDER_TITLE"] == "file"
    assert env["YT_OPERATION_ALIAS"] == spec["title"]
    assert "YT_AGENT_STATUS_PORT" in env
    assert "solomon_resolver_ports" not in spec["annotations"]


def test_connect_server_monium_metrics_without_secret(monium_connect_client):
    spark_conf = {
        SpytEnablers.YT_LOGS_KEY: "true",
        SpytEnablers.YT_METRICS_KEY: "true",
        "spark.ytsaurus.monium.tvm.clientId": "12345",
        "spark.metrics.conf.*.sink.solomon.app_alias": "test-app",
    }
    spec = start_connect_server(monium_connect_client, spark_conf=spark_conf)
    env = spec["tasks"]["driver"]["environment"]
    assert "ENABLE_MONIUM_LOGS_EXPORT" not in env
    assert env["SPARK_YT_METRICS_ENABLED"] == "true"
    assert env["YT_METRICS_SPARK_PUSH_PORT"]
    assert spec["annotations"]["solomon_resolver_tag"] == "spark"
    assert spec["annotations"]["solomon_resolver_ports"] == [
        int(env["YT_METRICS_PULL_PORT"]), int(env["YT_AGENT_STATUS_PORT"]),
    ]


def test_connect_server_monium_reuse_uses_secret_presence(monium_connect_client):
    spark_conf = {SpytEnablers.YT_LOGS_KEY: "true", "spark.ytsaurus.monium.tvm.clientId": "12345"}

    def settings_hash(secret):
        spec = start_connect_server(monium_connect_client, spark_conf=spark_conf, tvm_secret=secret)
        return spec["annotations"]["settings_hash"]

    with_logs = settings_hash("secret")
    assert with_logs != settings_hash(None)
    assert with_logs == settings_hash("other-secret")


@pytest.mark.parametrize("task,params,message", [
    ("driver", '{secure_vault={tvm_logs="test-secret"}}', "tvm_secret"),
    ("executor", b'{secure_vault={tvm_logs="test-secret"}}', "tvm_secret"),
    ("driver", '{secure_vault={tvm_logs="test-secret"}', "Invalid YSON"),
    ("driver", "1", "YSON map"),
])
def test_connect_server_rejects_vault_in_command(connect_server_spec_client, task, params, message):
    spark_conf = {f"spark.ytsaurus.{task}.operation.parameters": params}
    with pytest.raises(ValueError, match=message) as error:
        start_connect_server(connect_server_spec_client, spark_conf=spark_conf)
    assert "test-secret" not in str(error.value)


def test_connect_server_monium_rejects_empty_client_id(monium_connect_client):
    spark_conf = {SpytEnablers.YT_LOGS_KEY: "true", "spark.ytsaurus.monium.tvm.clientId": ""}
    with pytest.raises(ValueError) as error:
        start_connect_server(monium_connect_client, spark_conf=spark_conf, tvm_secret="secret")
    assert "spark.ytsaurus.monium.tvm.clientId" in str(error.value)


def test_connect_server_monium_disabled_by_cluster(connect_server_spec_client):
    spark_conf = {SpytEnablers.YT_LOGS_KEY: "true", SpytEnablers.YT_METRICS_KEY: "true"}
    spec = start_connect_server(connect_server_spec_client, spark_conf=spark_conf, tvm_secret="secret")
    assert "tvm_logs" not in spec.get("secure_vault", {})
    assert "YT_AGENT_STATUS_PORT" not in spec["tasks"]["driver"]["environment"]


def test_connect_server_spec_docker_auth_in_secure_vault(connect_server_spec_client, monkeypatch):
    docker_auth = {"username": "registry-user", "password": "registry-password"}
    docker_image = "registry.example.org/spark:custom"

    spec = start_connect_server(connect_server_spec_client, docker_image=docker_image, docker_auth=docker_auth)
    public_spec = start_connect_server(connect_server_spec_client, docker_image=docker_image)
    other_spec = start_connect_server(connect_server_spec_client, docker_image="registry.example.org/spark:other")

    assert spec["secure_vault"] == {"docker_auth": docker_auth}
    assert docker_auth["password"] not in spec["tasks"]["driver"]["command"]
    settings_hash = spec["annotations"]["settings_hash"]
    assert settings_hash == public_spec["annotations"]["settings_hash"]
    assert settings_hash != other_spec["annotations"]["settings_hash"]

    monkeypatch.setattr(spyt_connect, "Operation", lambda id, type, client: SimpleNamespace(id=id))
    monkeypatch.setattr(connect_server_spec_client, "list_operations", lambda **kwargs: {
        "operations": [{"id": "existing-operation", "type": "vanilla",
                        "runtime_parameters": {"annotations": spec["annotations"]}}],
    })
    for credentials in (None, docker_auth, {**docker_auth, "password": "other-password"}):
        operation = start_connect_server(
            connect_server_spec_client, docker_image=docker_image, docker_auth=credentials, reuse_existing=True,
        )
        assert operation.id == "existing-operation"


def test_connect_server_spec_rpc_proxy_memory_overhead_affects_reuse(connect_server_spec_client):
    default_spec = start_connect_server(connect_server_spec_client)
    explicit_spec = start_connect_server(
        connect_server_spec_client, driver_memory_overhead="1G",
    )
    custom_spec = start_connect_server(
        connect_server_spec_client, driver_memory_overhead="512M",
    )
    assert default_spec["annotations"]["settings_hash"] == explicit_spec["annotations"]["settings_hash"]
    assert default_spec["annotations"]["settings_hash"] != custom_spec["annotations"]["settings_hash"]


def test_connect_server_spec_versions_affect_reuse(connect_server_spec_client):
    def settings_hash(**kwargs):
        spec = spyt_connect.start_connect_server(connect_server_spec_client, **kwargs)
        return spec["annotations"]["settings_hash"]

    default_hash = settings_hash()
    assert settings_hash(
        spyt_version=spyt_connect.default_spyt_version,
        spark_version=spyt_connect.default_spark_version,
    ) == default_hash
    assert settings_hash(spyt_version=None, spark_version=None) == default_hash
    assert len({
        default_hash,
        settings_hash(spyt_version="2.11.0"),
        settings_hash(spark_version="4.1.2"),
        settings_hash(spyt_version="2.11.0", spark_version="4.1.2"),
    }) == (
        len({spyt_connect.default_spyt_version, "2.11.0"})
        * len({spyt_connect.default_spark_version, "4.1.2"})
    )


@pytest.mark.parametrize("files", [None, [], ["//tmp/config file", "yt:///tmp/file's-$name"]])
@pytest.mark.parametrize("jars", [None, [], ["//tmp/first.jar", "yt:///tmp/second jar.jar"]])
def test_connect_server_spec_files_and_jars(connect_server_spec_client, files, jars):
    spec = spyt_connect.start_connect_server(connect_server_spec_client, files=files, jars=jars)
    command = shlex.split(spec["tasks"]["driver"]["command"])

    for flag, paths, expected in [
        ("--files", files, "yt:///tmp/config file,yt:///tmp/file's-$name"),
        ("--jars", jars, "yt:///tmp/first.jar,yt:///tmp/second jar.jar"),
    ]:
        if paths:
            assert command.count(flag) == 1
            index = command.index(flag)
            assert command[index + 1] == expected
            assert index < command.index("spark-internal")
        else:
            assert flag not in command


def test_connect_server_spec_plugins(connect_server_spec_client, monkeypatch):
    monkeypatch.setattr(spyt_connect, "read_global_conf", lambda client: {
        "plugins": {
            "first": "//home/plugin/first",
            "second": "//home/plugin/second",
        },
    })
    read_version_config = spyt_conf.get
    plugin_configs = {
        "//home/plugin/version/conf": {
            "file_paths": ["//home/plugin/version.jar"],
            "spark_conf": {"spark.driver.extraClassPath": "version.jar", "spark.test.override": "plugin"},
        },
        "//home/plugin/second/conf": {
            "file_paths": ["//home/plugin/second.jar", "//home/plugin/config.txt"],
            "spark_conf": {"spark.executor.extraJavaOptions": "--enable-native-access=ALL-UNNAMED"},
        },
    }

    def read_version_config_with_plugins(path, client):
        if str(path) in plugin_configs:
            return deepcopy(plugin_configs[str(path)])
        config = read_version_config(path, client)
        config["plugins"] = {"first": "//home/plugin/version"}
        return config

    monkeypatch.setattr(spyt_conf, "get", read_version_config_with_plugins)

    default_spec = start_connect_server(connect_server_spec_client)
    spec = start_connect_server(connect_server_spec_client, plugins=["first", "second"])
    reordered_spec = start_connect_server(connect_server_spec_client, plugins=["second", "first"])

    assert spec["tasks"]["driver"]["file_paths"] == [
        *default_spec["tasks"]["driver"]["file_paths"],
        "//home/plugin/version.jar", "//home/plugin/second.jar", "//home/plugin/config.txt",
    ]
    assert spec["annotations"]["settings_hash"] != default_spec["annotations"]["settings_hash"]
    assert spec["annotations"]["settings_hash"] == reordered_spec["annotations"]["settings_hash"]
    command = shlex.split(spec["tasks"]["driver"]["command"])
    assert "spark.driver.extraClassPath=version.jar" in command
    assert "spark.executor.extraJavaOptions=--enable-native-access=ALL-UNNAMED" in command

    spark_conf = {"spark.test.override": "caller", "spark.test.caller": "value"}
    custom_spec = start_connect_server(connect_server_spec_client, plugins=["first", "second"], spark_conf=spark_conf)
    command = shlex.split(custom_spec["tasks"]["driver"]["command"])
    assert "spark.test.override=caller" in command
    assert "spark.test.override=plugin" not in command
    assert "spark.test.caller=value" in command
    assert "spark.driver.extraClassPath=version.jar" in command
    assert spark_conf == {"spark.test.override": "caller", "spark.test.caller": "value"}

    plugin_configs["//home/plugin/version/conf"]["spark_conf"]["spark.driver.extraClassPath"] = "updated.jar"
    updated_spec = start_connect_server(connect_server_spec_client, plugins=["first", "second"])
    assert updated_spec["annotations"]["settings_hash"] != spec["annotations"]["settings_hash"]


@pytest.mark.parametrize("key, separator", [
    ("spark.driver.extraJavaOptions", " "),
    ("spark.executor.extraJavaOptions", " "),
    ("spark.driver.extraClassPath", ":"),
    ("spark.executor.extraClassPath", ":"),
])
@pytest.mark.parametrize("existing", [None, "", "existing"])
def test_connect_server_extends_plugin_spark_conf(connect_server_spec_client, monkeypatch, key, separator, existing):
    monkeypatch.setattr(spyt_connect, "read_global_conf", lambda client: {
        "plugins": {"first": "//home/plugin/first", "second": "//home/plugin/second"},
    })
    read_version_config = spyt_conf.get

    def read_config(path, client):
        if str(path).endswith("/conf"):
            value = "first" if str(path) == "//home/plugin/first/conf" else "second"
            return {"spark_conf": {key: value}}
        return read_version_config(path, client)

    monkeypatch.setattr(spyt_conf, "get", read_config)
    spark_conf = {} if existing is None else {key: existing}
    original = spark_conf.copy()
    spec = start_connect_server(connect_server_spec_client, plugins=["first", "second"], spark_conf=spark_conf)
    command = shlex.split(spec["tasks"]["driver"]["command"])
    expected = separator.join(([existing] if existing else []) + ["first", "second"])
    if key == "spark.driver.extraJavaOptions":
        expected += " -Djava.net.preferIPv6Addresses=False"
    assert f"{key}={expected}" in command
    assert spark_conf == original


@pytest.mark.parametrize("prefer_ipv6", [False, True])
@pytest.mark.parametrize("existing", [None, "", "-Dcaller=value"])
def test_connect_server_plugin_preserves_ipv6(connect_server_spec_client, monkeypatch, prefer_ipv6, existing):
    monkeypatch.setattr(spyt_connect, "read_global_conf", lambda client: {
        "plugins": {"test-plugin": "//home/plugin"},
    })
    read_version_config = spyt_conf.get
    key = "spark.driver.extraJavaOptions"

    def read_config(path, client):
        if str(path) == "//home/plugin/conf":
            return {"spark_conf": {key: "--enable-native-access=ALL-UNNAMED"}}
        return read_version_config(path, client)

    monkeypatch.setattr(spyt_conf, "get", read_config)
    spark_conf = {} if existing is None else {key: existing}
    original = spark_conf.copy()
    spec = start_connect_server(
        connect_server_spec_client, prefer_ipv6=prefer_ipv6, plugins=["test-plugin"], spark_conf=spark_conf)
    command = shlex.split(spec["tasks"]["driver"]["command"])
    values = [command[i + 1] for i, arg in enumerate(command[:-1])
              if arg == "--conf" and command[i + 1].startswith(key + "=")]

    expected = " ".join(([existing] if existing else []) + [
        "--enable-native-access=ALL-UNNAMED", f"-Djava.net.preferIPv6Addresses={prefer_ipv6}",
    ])
    assert values == [f"{key}={expected}"]
    assert spark_conf == original


@pytest.mark.parametrize("key, separator", [
    ("spark.driver.extraJavaOptions", " "),
    ("spark.executor.extraJavaOptions", " "),
    ("spark.driver.extraClassPath", ":"),
    ("spark.executor.extraClassPath", ":"),
    ("spark.test.override", None),
])
def test_connect_server_plugin_order_affects_reuse(connect_server_spec_client, monkeypatch, key, separator):
    monkeypatch.setattr(spyt_connect, "read_global_conf", lambda client: {
        "plugins": {"first": "//home/plugin/first", "second": "//home/plugin/second"},
    })
    read_version_config = spyt_conf.get

    def read_config(path, client):
        if str(path).endswith("/conf"):
            value = "first" if str(path) == "//home/plugin/first/conf" else "second"
            return {"spark_conf": {key: value}}
        return read_version_config(path, client)

    monkeypatch.setattr(spyt_conf, "get", read_config)
    spec = start_connect_server(connect_server_spec_client, plugins=["first", "second"])
    repeated = start_connect_server(connect_server_spec_client, plugins=["first", "second"])
    reversed_spec = start_connect_server(connect_server_spec_client, plugins=["second", "first"])

    for ordered_spec, values in [(spec, ["first", "second"]), (reversed_spec, ["second", "first"])]:
        expected = separator.join(values) if separator else values[-1]
        if key == "spark.driver.extraJavaOptions":
            expected += " -Djava.net.preferIPv6Addresses=False"
        assert f"{key}={expected}" in shlex.split(ordered_spec["tasks"]["driver"]["command"])
    assert spec["annotations"]["settings_hash"] == repeated["annotations"]["settings_hash"]
    assert spec["annotations"]["settings_hash"] != reversed_spec["annotations"]["settings_hash"]


@pytest.mark.parametrize("option", ["files", "jars"])
@pytest.mark.parametrize("path", ["//tmp/first,second", "yt:///tmp/first,second"])
def test_connect_server_rejects_commas(option, path):
    with pytest.raises(ValueError, match=f"{option} path .* contains a comma"):
        start_connect_server(None, **{option: [path]})


def test_connect_server_command_quoting(connect_server_spec_client, tmp_path):
    title = "Connect \"server\" 'name' $HOME $(false) `false`"
    conf_value = "value with spaces; $HOME $(false) 'quotes'"
    files = ["//tmp/file's name", "yt:///tmp/$HOME"]
    spec = start_connect_server(
        connect_server_spec_client, title=title, files=files,
        spark_conf={"spark.test.value": conf_value},
    )
    command = spec["tasks"]["driver"]["command"].split(" && ", 1)[1]
    spark_submit = tmp_path / "spark" / "bin" / "spark-submit"
    spark_submit.parent.mkdir(parents=True)
    spark_submit.write_text("#!/bin/sh\nprintf '%s\\0' \"$@\"\n")
    spark_submit.chmod(0o755)

    result = subprocess.run(
        ["/bin/sh", "-c", command], cwd=tmp_path,
        env={**os.environ, "YT_OPERATION_ID": "test-operation-id"},
        capture_output=True, text=True, check=True,
    )
    args = result.stdout.rstrip("\0").split("\0")
    assert args[args.index("--name") + 1] == title
    assert args[args.index("--files") + 1] == "yt:///tmp/file's name,yt:///tmp/$HOME"
    conf = [args[index + 1] for index, arg in enumerate(args) if arg == "--conf"]
    assert f"spark.test.value={conf_value}" in conf
    assert "spark.ytsaurus.driver.operation.id=test-operation-id" in conf
    assert args[-1] == "spark-internal"


def test_connect_server_spec_dependencies_affect_reuse(connect_server_spec_client):
    def settings_hash(**kwargs):
        spec = spyt_connect.start_connect_server(connect_server_spec_client, **kwargs)
        return spec["annotations"]["settings_hash"]

    default_hash = settings_hash()
    assert settings_hash(files=None, jars=None) == default_hash
    assert settings_hash(files=[], jars=[]) == default_hash
    assert settings_hash(files=["//tmp/file"], jars=["//tmp/dep.jar"]) == settings_hash(
        files=["yt:///tmp/file"], jars=["yt:///tmp/dep.jar"],
    )
    assert len({
        default_hash,
        settings_hash(files=["//tmp/file"]),
        settings_hash(files=["//tmp/other"]),
        settings_hash(jars=["//tmp/dep.jar"]),
        settings_hash(jars=["//tmp/other.jar"]),
        settings_hash(files=["//tmp/file"], jars=["//tmp/dep.jar"]),
    }) == 6


@pytest.mark.parametrize("reverse_files", [False, True])
@pytest.mark.parametrize("reverse_jars", [False, True])
def test_connect_server_reuses_reordered_dependencies(
    connect_server_spec_client, monkeypatch, reverse_files, reverse_jars,
):
    files = ["//tmp/first.txt", "//tmp/second.txt"]
    jars = ["//tmp/first.jar", "//tmp/second.jar"]
    spec = start_connect_server(connect_server_spec_client, files=files, jars=jars)
    settings_hash = spec["annotations"]["settings_hash"]
    reordered_files = files[::-1] if reverse_files else files
    reordered_jars = jars[::-1] if reverse_jars else jars
    reordered_spec = start_connect_server(
        connect_server_spec_client, files=reordered_files, jars=reordered_jars,
    )
    assert reordered_spec["annotations"]["settings_hash"] == settings_hash

    operation_id = "1-2-3-4"
    monkeypatch.setattr(
        spyt_connect, "Operation", lambda id, type, client: SimpleNamespace(id=id),
    )
    monkeypatch.setattr(connect_server_spec_client, "list_operations", lambda **kwargs: {
        "operations": [{
            "id": operation_id,
            "type": "vanilla",
            "runtime_parameters": {"annotations": {"settings_hash": settings_hash}},
        }],
    })
    reused_operation = start_connect_server(
        connect_server_spec_client, files=reordered_files, jars=reordered_jars,
        reuse_existing=True,
    )
    assert reused_operation.id == operation_id


def test_connect_server_files_and_jars(yt_client, tmp_dir, spark_connect_session_factory):
    file_path = f"{tmp_dir}/message.txt"
    jar_path = f"{tmp_dir}/deps.jar"
    yt_client.create("file", file_path)
    yt_client.write_file(file_path, b"file-dep-loaded")
    upload_file(yt_client, "jobs/deps.jar", jar_path)

    operation = start_connect_server(yt_client, files=[file_path], jars=[jar_path])
    try:
        endpoint = wait_for_spark_connect_endpoint(yt_client, operation.id)
        with spark_connect_session_factory(endpoint=endpoint) as spark:
            @f.udf(StringType())
            def read_file():
                """Read server-wide files outside Connect's isolated session artifact directory."""
                import os

                with open(os.path.join(os.environ["HOME"], "message.txt")) as file:
                    return file.read()

            result = spark.range(1).select(
                read_file().alias("file_value"),
                f.expr("reflect('org.example.JarDep', 'value')").alias("jar_value"),
            ).collect()
            assert result == [Row(file_value="file-dep-loaded", jar_value="jar-dep-loaded")]
    finally:
        yt_client.complete_operation(operation.id)


def test_connect_server_settings_hash_is_deterministic():
    first_settings = {
        "nested": {"second": 2, "first": 1},
        "items": [{"second": 2, "first": 1}, "value"],
        "file": yt_yson.to_yson_type(
            "//tmp/file",
            attributes={"file_name": "file", "executable": True},
        ),
    }
    second_settings = {
        "file": yt_yson.to_yson_type(
            "//tmp/file",
            attributes={"executable": True, "file_name": "file"},
        ),
        "items": [{"first": 1, "second": 2}, "value"],
        "nested": {"first": 1, "second": 2},
    }

    assert spyt_connect._connect_server_settings_hash(first_settings) == \
        spyt_connect._connect_server_settings_hash(second_settings)
    second_settings["items"].reverse()
    assert spyt_connect._connect_server_settings_hash(first_settings) != \
        spyt_connect._connect_server_settings_hash(second_settings)


def test_wait_for_spark_connect_endpoint_checks_reachability(monkeypatch):
    class Connection:
        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc_value, traceback):
            pass

    class Client:
        call_count = 0

        def get_operation(self, operation_id):
            assert operation_id == "operation-id"
            self.call_count += 1
            return {
                "state": "running",
                "runtime_parameters": {
                    "annotations": {
                        "spark_connect_endpoint": "[::1]:27080",
                    },
                },
            }

    connection_attempt_count = 0

    def create_connection(address, timeout):
        nonlocal connection_attempt_count
        connection_attempt_count += 1
        assert address == ("::1", 27080)
        assert timeout <= 1
        if connection_attempt_count == 1:
            raise TimeoutError
        return Connection()

    monkeypatch.setattr(spyt_connect.socket, "create_connection", create_connection)
    monkeypatch.setattr(spyt_connect.time, "sleep", lambda timeout: None)

    client = Client()
    endpoint = wait_for_spark_connect_endpoint(client, "operation-id")

    assert endpoint == "[::1]:27080"
    assert client.call_count == 2
    assert connection_attempt_count == 2


@pytest.mark.parametrize("state", ["failed", "aborted"])
@pytest.mark.parametrize("endpoint", [None, "localhost:27080"])
def test_wait_for_spark_connect_endpoint_unsuccessful_operation(monkeypatch, state, endpoint):
    class Client:
        def get_operation(self, operation_id):
            assert operation_id == "operation-id"
            return {
                "state": state,
                "result": {"error": {"code": 1, "message": "Driver job aborted"}},
                "runtime_parameters": {
                    "annotations": {"spark_connect_endpoint": endpoint},
                },
            }

    def unexpected_call(*args, **kwargs):
        pytest.fail("Failed operations must not probe the endpoint or wait")

    monkeypatch.setattr(spyt_connect.socket, "create_connection", unexpected_call)
    monkeypatch.setattr(spyt_connect.time, "sleep", unexpected_call)

    with pytest.raises(RuntimeError, match=f"Operation operation-id {state}") as exc_info:
        wait_for_spark_connect_endpoint(Client(), "operation-id")
    assert exc_info.value.__cause__.message == "Driver job aborted"


@pytest.mark.timeout(210)
def test_malformed_configuration_stops_server(yt_client) -> None:
    """Fail the driver when Spark Connect crashes during session initialization."""
    config_key = "spark.sql.shuffle.partitions"
    operation = start_connect_server(
        yt_client,
        spark_conf={config_key: "malformed"},
        fail_on_job_restart=True,
    )
    try:
        startup_deadline = time.monotonic() + 120
        while time.monotonic() < startup_deadline:
            operation_state = yt_client.get_operation_state(operation.id)
            jobs = yt_client.list_jobs(operation.id)["jobs"]
            if any(job.get("stderr_size", 0) > 0 for job in jobs):
                break
            if operation_state.is_finished():
                pytest.fail(f"Driver did not start; operation state: {operation_state}")
            time.sleep(1)
        else:
            pytest.fail(f"Driver did not start within 120 seconds; "
                        f"operation state: {operation_state}")

        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            operation_state = yt_client.get_operation_state(operation.id)
            if operation_state.is_finished():
                break
            time.sleep(1)
        else:
            pytest.fail(f"Driver did not terminate within 60 seconds; "
                        f"operation state: {operation_state}")

        jobs = yt_client.list_jobs(operation.id)["jobs"]
        assert len(jobs) == 1
        stderr = yt_client.get_job_stderr(operation.id, jobs[0]["id"]).read().decode()
        assert "Spark connect server failed" in stderr, stderr
        assert "org.apache.spark.sql.connect.service.SparkConnectServer" in stderr, stderr
        assert config_key in stderr and "malformed" in stderr, stderr
        assert str(yt_client.get_operation_state(operation.id)) == "failed", stderr
    finally:
        if not yt_client.get_operation_state(operation.id).is_finished():
            yt_client.abort_operation(operation.id)


@pytest.mark.timeout(300)
@pytest.mark.parametrize("max_retries", [None, 0, 2], ids=["default", "disabled", "custom"])
def test_executor_startup_failure_stops_server(yt_client, max_retries) -> None:
    """Fail the driver when YTsaurus rejects the executor operation at startup."""
    pool_tree = "missing-connect-executor-pool-tree"
    spark_conf = {
        "spark.ytsaurus.executor.operation.parameters": yt_yson.dumps({
            "pool_trees": [pool_tree],
        }).decode(),
    }
    if max_retries is not None:
        spark_conf["spark.ytsaurus.executor.operation.start.maxRetries"] = str(max_retries)
    operation = start_connect_server(
        yt_client,
        spark_conf=spark_conf,
        fail_on_job_restart=True,
    )
    try:
        deadline = time.monotonic() + 240
        stderr = ""
        while time.monotonic() < deadline:
            jobs = yt_client.list_jobs(operation.id)["jobs"]
            if jobs:
                stderr = yt_client.get_job_stderr(operation.id, jobs[0]["id"]).read().decode()
            if yt_client.get_operation_state(operation.id).is_finished():
                break
            time.sleep(1)
        assert pool_tree in stderr, stderr
        assert "startExecutors" in stderr, stderr
        attempts = (5 if max_retries is None else max_retries) + 1
        assert f"Operation failed after {attempts} attempts" in stderr, stderr
        assert str(yt_client.get_operation_state(operation.id)) == "failed", stderr
    finally:
        if not yt_client.get_operation_state(operation.id).is_finished():
            yt_client.abort_operation(operation.id)


def test_idle_shutdown(yt_client):
    idle_timeout_seconds = 30
    spark_conf = {"spark.ytsaurus.connect.idle.timeout": f"{idle_timeout_seconds}s"}
    operation = start_connect_server(yt_client, spark_conf=spark_conf)
    start = time.time()
    assert str(wait_for_operation(yt_client, operation.id)) == "completed"
    finish = time.time()
    assert finish - start > idle_timeout_seconds


def test_idle_timeout_during_persist(spark_connect_session_factory):
    idle_timeout_seconds = 15

    # persist sends AnalyzePlan before any Spark job starts.
    @f.udtf
    class SlowAnalysis:
        @staticmethod
        def analyze():
            # Allow for the server's 10-second idle check interval.
            time.sleep(25)
            return AnalyzeResult(schema=StructType().add("value", IntegerType()))

        def eval(self):
            yield (1,)

    spark_conf = {"spark.ytsaurus.connect.idle.timeout": f"{idle_timeout_seconds}s"}
    with spark_connect_session_factory(spark_conf=spark_conf) as spark:
        spark.client.set_retry_policies([])
        df = SlowAnalysis()
        started = time.monotonic()
        df.persist()
        assert time.monotonic() - started > idle_timeout_seconds
        assert spark.range(1).collect() == [Row(id=0)]


def test_two_servers(yt_client):
    grpc_port = 27080
    op1, op2 = None, None
    try:
        op1 = start_connect_server(yt_client, grpc_port_start=grpc_port)
        endpoint_1 = wait_for_spark_connect_endpoint(yt_client, op1.id)
        assert endpoint_1 == f"localhost:{grpc_port}"

        op2 = start_connect_server(yt_client, grpc_port_start=grpc_port)
        endpoint_2 = wait_for_spark_connect_endpoint(yt_client, op2.id)
        assert endpoint_2 == f"localhost:{grpc_port + 1}"
    finally:
        for op in [op1, op2]:
            if op:
                yt_client.complete_operation(op.id)


def test_reuse_existing_server(yt_client):
    title = "Spark connect reuse test"
    operations = {}
    try:
        operation = start_connect_server(yt_client, title=title)
        operations[operation.id] = operation
        wait_for_spark_connect_endpoint(yt_client, operation.id)

        reused_operation = start_connect_server(yt_client, title=title, reuse_existing=True)
        operations[reused_operation.id] = reused_operation
        assert reused_operation.id == operation.id

        different_operation = start_connect_server(
            yt_client,
            title=title,
            reuse_existing=True,
            executor_memory="3G",
        )
        operations[different_operation.id] = different_operation
        assert different_operation.id != operation.id
        wait_for_spark_connect_endpoint(yt_client, different_operation.id)
    finally:
        for operation in operations.values():
            yt_client.complete_operation(operation.id)


def test_abort_driver_job_stops_operation(yt_client):
    operation = start_connect_server(yt_client, fail_on_job_restart=True)
    try:
        wait_for_spark_connect_endpoint(yt_client, operation.id)
        driver_jobs = yt_client.list_jobs(operation.id, job_state="running")["jobs"]
        assert len(driver_jobs) == 1

        yt_client.abort_job(driver_jobs[0]["id"])

        operation_state = wait_for_operation(yt_client, operation.id)
        assert str(operation_state) == "failed"
    finally:
        if not yt_client.get_operation_state(operation.id).is_finished():
            yt_client.complete_operation(operation.id)


@pytest.fixture
def connect_proxy_memory_pressure(yt_client, tmp_dir, monkeypatch):
    deadline = time.monotonic() + 60
    node = None
    while node is None:
        for candidate in yt_client.list("//sys/cluster_nodes"):
            resource_path = f"//sys/cluster_nodes/{candidate}/orchid/exec_node/job_resource_manager"
            resources = yt_client.get(resource_path)
            if all(resources[kind]["user_slots"] == 0 for kind in ("acquired_resources", "releasing_resources")):
                node = str(candidate)
                break
        assert node is not None or time.monotonic() < deadline, "No execution node became idle within 60 seconds."
        if node is None:
            time.sleep(0.5)

    pressure_operation = None
    cluster_paths = []

    def apply_memory_pressure():
        nonlocal pressure_operation
        resources = yt_client.get(resource_path)
        # The warmed-up driver is already accounted for. Reserve spare memory, leaving
        # 128 MiB for the pressure job's proxy and 256 MiB for node memory fluctuations.
        pressure_memory = (resources["resource_limits"]["user_memory"]
                           - resources["acquired_resources"]["user_memory"]
                           - resources["releasing_resources"]["user_memory"] - (128 + 256) * 1024 ** 2)
        assert pressure_memory > 0, f"Node {node} has insufficient memory for the reproduction: {resources}."
        pressure_spec = {
            "scheduling_tag_filter": node,
            "fail_on_job_restart": True,
            "tasks": {"pressure": {
                "command": "while true; do sleep 60; done",
                "job_count": 1,
                "cpu_limit": 0.1,
                "memory_limit": pressure_memory,
                "memory_reserve_factor": 1.0,
            }},
        }
        pressure_operation = yt_client.run_operation(VanillaSpecBuilder().spec(pressure_spec), sync=False)
        deadline = time.monotonic() + 60
        while not yt_client.list_jobs(pressure_operation.id, job_state="running")["jobs"]:
            error = pressure_operation.get_error()
            if error is not None:
                raise error
            assert time.monotonic() < deadline, f"The pressure job did not start on node {node}."
            time.sleep(0.5)

        connection = yt_client.get("//sys/@cluster_connection")
        prefix = f"connect-memory-{tmp_dir.rsplit('/', 1)[1]}"
        # Native connections for a large cluster directory reproduce the proxy's
        # production-scale footprint through normal initialization, without allocation hooks.
        for index in range(96):
            cluster_name = f"{prefix}-{index}"
            cluster_connection = deepcopy(connection)
            cluster_connection["cluster_name"] = cluster_name
            cell_id = str(cluster_connection["primary_master"]["cell_id"]).split("-")
            # Separate cell tags keep the entries distinct in the native cluster directory.
            cell_id[2] = f"{((20000 + index) << 16) | (int(cell_id[2], 16) & 0xffff):x}"
            cluster_connection["primary_master"]["cell_id"] = "-".join(cell_id)
            cluster_connection["secondary_masters"] = []
            path = f"//sys/clusters/{cluster_name}"
            cluster_paths.append(path)
            yt_client.set(path, cluster_connection)
        return pressure_operation

    try:
        spec_overrides = deepcopy(yt_client.config["spec_overrides"])
        spec_overrides["scheduling_tag_filter"] = str(node)
        monkeypatch.setitem(yt_client.config, "spec_overrides", spec_overrides)
        yield node, apply_memory_pressure
    finally:
        try:
            if pressure_operation is not None:
                yt_client.abort_operation(pressure_operation.id)
        finally:
            for path in cluster_paths:
                yt_client.remove(path, recursive=True, force=True)


@pytest.mark.timeout(360)
def test_connect_server_rpc_proxy_resource_overdraft(
    yt_client, tmp_dir, spark_connect_session_factory, connect_proxy_memory_pressure,
):
    node, apply_memory_pressure = connect_proxy_memory_pressure
    table_path = f"{tmp_dir}/proxy_memory_input"
    rows = [{"id": value} for value in range(100)]
    yt_client.create("table", table_path, attributes={"schema": [{"name": "id", "type": "int64"}]})
    yt_client.write_table(table_path, rows)

    operation = start_connect_server(
        yt_client, driver_memory="1G", fail_on_job_restart=True,
        spark_conf={
            "spark.ytsaurus.rpc.job.proxy.enabled": "true",
            # Keep executor CPU and memory reservations off the node used for proxy pressure.
            "spark.ytsaurus.executor.operation.parameters": yt_yson.dumps({
                "scheduling_tag_filter": f"!{node}",
            }).decode(),
        },
    )
    try:
        endpoint = wait_for_spark_connect_endpoint(yt_client, operation.id, timeout=120)
        with spark_connect_session_factory(endpoint=endpoint) as spark:
            assert_items_equal(spark.read.yt(table_path).collect(), [Row(**row) for row in rows])
        pressure_operation = apply_memory_pressure()
        deadline = time.monotonic() + 120
        proxy_memory = 0
        # 96 directory entries produce about 850 MiB of proxy memory. Wait until most
        # connections are initialized, well above the proxy's 128 MiB reservation.
        while proxy_memory < 768 * 1024 ** 2:
            for running_operation in (operation, pressure_operation):
                error = running_operation.get_error()
                if error is not None:
                    raise error
            progress = yt_client.get_operation(operation.id, attributes=["progress"])["progress"]
            samples = progress.get("job_statistics_v2", {}).get("job_proxy", {}).get("max_memory", [])
            proxy_memory = max((sample["summary"]["max"] for sample in samples
                                if sample["tags"]["job_type"] == "driver"), default=0)
            assert time.monotonic() < deadline, f"Proxy memory did not grow under pressure: {proxy_memory} bytes."
            time.sleep(0.5)
        with spark_connect_session_factory(endpoint=endpoint) as spark:
            assert_items_equal(spark.read.yt(table_path).collect(), [Row(**row) for row in rows])
    finally:
        if not yt_client.get_operation_state(operation.id).is_finished():
            yt_client.abort_operation(operation.id)


def test_web_ui_endpoint(yt_client):
    operation = start_connect_server(yt_client)
    try:
        web_ui_endpoint = None
        timeout = 30
        while not web_ui_endpoint and timeout > 0:
            operation_data = yt_client.get_operation(operation.id)
            web_ui_endpoint = (reduce(lambda map, key: map[key] if map and key in map else None,
                                      ["runtime_parameters", "annotations", "description", "Web UI"], operation_data))
            time.sleep(1)
            timeout -= 1

        assert web_ui_endpoint, "Web UI endpoint not set in Spark Connect driver operation"
        assert web_ui_endpoint.attributes.get("_type_tag") == "url"
    finally:
        yt_client.complete_operation(operation.id)


def _test_base_request(spark):
    df = spark.range(0, 93)
    result = df.groupBy((f.col("id") % 4).alias("rem")).count().collect()
    expected = [
        Row(rem=0, count=24),
        Row(rem=1, count=23),
        Row(rem=2, count=23),
        Row(rem=3, count=23),
    ]
    assert_items_equal(result, expected)


def test_base_request(spark_connect_session_factory):
    with spark_connect_session_factory() as spark:
        _test_base_request(spark)


def test_base_request_inner_cluster(yt_client, spyt_cluster, spark_connect_session_factory):
    endpoint = start_connect_server_inner_cluster(yt_client, spyt_cluster.discovery_path)
    with spark_connect_session_factory(endpoint=endpoint) as spark:
        _test_base_request(spark)


@pytest.mark.parametrize("distributed_reading", [False, True], ids=["optimized", "conflicting-settings"])
def test_sorted_table_join(yt_client, tmp_dir, spark_connect_session_factory, capsys, distributed_reading):
    keys = ["key1", "key2"]
    schema = [{"name": key, "type": "int64", "sort_order": "ascending"} for key in keys]
    schema.append({"name": "value", "type": "int64"})
    left_path = f"{tmp_dir}/left"
    right_path = f"{tmp_dir}/right"

    # Use sorted inputs with overlapping composite keys and different chunk boundaries.
    for path, start, chunk_size in [(left_path, 0, 6), (right_path, 3, 8)]:
        yt_client.create("table", path, attributes={"schema": schema})
        rows = [
            {"key1": i // 4, "key2": i % 4, "value": -1 if path == right_path and i == 8 else i}
            for i in range(start, start + 16)
        ]
        for offset in range(0, len(rows), chunk_size):
            yt_client.write_table(TablePath(path, append=True), rows[offset : offset + chunk_size])
        assert yt_client.get(f"{path}/@chunk_count") > 1

    with spark_connect_session_factory() as spark:
        spark.conf.set("spark.sql.adaptive.enabled", "false")
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
        spark.conf.set(PLAN_OPTIMIZATION_CONF, "true")
        spark.conf.set(KEY_PARTITIONING_SORTED_TABLES_CONF, "true")
        spark.conf.set(YT_DISTRIBUTED_READING_CONF, str(distributed_reading).lower())
        spark.conf.set(YT_PARTITIONING_CONF, "false")
        spark.conf.set("spark.sql.files.openCostInBytes", "0")

        left = spark.read.option("readParallelism", 2).yt(left_path).alias("left")
        right = spark.read.option("readParallelism", 3).yt(right_path).alias("right")
        joined = left.join(right, keys, "inner").select(
            *keys,
            f.col("left.value").alias("left_value"),
            f.col("right.value").alias("right_value"),
        )

        if distributed_reading:
            with pytest.raises(
                IllegalArgumentException,
                match=(
                    r"read\.planOptimization\.enabled and read\.ytDistributedReading\.enabled "
                    r"cannot be both enabled simultaneously"
                ),
            ):
                joined.explain()
            return

        expected = [(i // 4, i % 4, i, -1 if i == 8 else i) for i in range(3, 16)]
        result = joined.withColumn("partition_id", f.spark_partition_id()).collect()
        assert_items_equal([row[:-1] for row in result], expected)
        # The two left splits and three right splits have three distinct internal boundaries.
        assert len({row.partition_id for row in result}) == 4

        capsys.readouterr()
        joined.explain()
        plan = capsys.readouterr().out
        assert "SortMergeJoin" in plan, plan
        assert plan.count("FakeHashExchange") == 2, plan
        assert not re.search(r"\b(?:Sort|Exchange)\b", plan), plan


def test_custom_types(yt_client, tmp_dir, spark_connect_session_factory):
    path = f"{tmp_dir}/table_with_custom_types"
    yt_client.create("table", path, attributes={"schema": [
        {"name": "id", "type": "uint64"},
        {"name": "json_field", "type_v3": "json"},
        {"name": "uuid_field", "type_v3": "uuid"},
        {"name": "yson_field", "type_v3": {"type_name": "optional", "item": "yson"}}
    ]})

    yt_yson_rows = [
        {"string": "string1", "int": 1234567890},
        {"string": "string2", "short": 321, "long": 6347568734657887},
        None
    ]

    def generate_row(id):
        return {
            "id": id,
            "json_field": "{" + ",".join([f'"key_{x}": {x*x}' for x in range(1, (id % 10) + 1)]) + "}",
            "uuid_field": b'\x16m\xca\xbd\xec\xcbO\xa3\xa1\x19\xd1A\xceaG*',
            "yson_field": yt_yson_rows[id % 3]
        }

    rows = [generate_row(id) for id in chain(range(1, 11), range(1 << 63, (1 << 63) + 5))]
    yt_client.write_table(path, rows)

    expected_rows = [
        Row(id=row["id"],
            json_field=row["json_field"],
            uuid_field="bdca6d16-cbec-a34f-a119-d141ce61472a",
            yson_field= bytearray(yt_yson.dumps(row["yson_field"], "binary")) if row["yson_field"] else None)
        for row in rows
    ]

    yt_yson_json = [
        '{"int":1234567890,"string":"string1"}',
        '{"long":6347568734657887,"short":321,"string":"string2"}',
        None
    ]
    expected_variant_rows = [Row(id=row["id"], yson_json=yt_yson_json[row["id"] % 3]) for row in rows]

    with spark_connect_session_factory() as spark:
        df = spark.read.yt(path)
        result = df.collect()
        assert_items_equal(result, expected_rows)

        spark.conf.set(YSON_AS_VARIANT_CONF, "true")
        variant_df = spark.read.yt(path)
        assert variant_df.schema["yson_field"].dataType.typeName() == "variant"
        variant_result = variant_df.selectExpr("id", "to_json(yson_field) AS yson_json").collect()
        assert_items_equal(variant_result, expected_variant_rows)


def test_write_variant_as_yson(yt_client, tmp_dir, spark_connect_session_factory):
    path = f"{tmp_dir}/variant_from_connect"

    with spark_connect_session_factory() as spark:
        spark.sql("""select parse_json('{"a":18446744073709551615}') as v""").write.yt(path)

    assert list(yt_client.read_table(path)) == [{"v": {"a": 2 ** 64 - 1}}]
    column_types = {column["name"]: column["type_v3"] for column in yt_client.get(f"{path}/@schema")}
    assert column_types["v"] == {"type_name": "optional", "item": "yson"}


def test_sql_mixed_sort_orders(yt_client, tmp_dir, spark_connect_session_factory):
    path = f"{tmp_dir}/mixed_sort_orders"

    with spark_connect_session_factory() as spark:
        test_data = [
            (2023, "Electronics", 2.5, "Laptop X1"),
            (2023, "Electronics", 1.2, "Tablet Pro"),
            (2023, "Clothing", 0.8, "Jacket Winter"),
            (2022, "Electronics", 3.1, "Desktop Gamer"),
            (2022, "Clothing", 0.5, "T-Shirt Summer"),
            (2022, "Books", 1.0, "Novel BestSeller"),
            (2021, "Electronics", 2.8, "Laptop Old"),
            (2021, "Books", 0.9, "Science Physics")
        ]

        expected = [
            {'year': 2023, 'category': 'Clothing', 'weight_kg': 0.8, 'product_name': 'Jacket Winter'},
            {'year': 2023, 'category': 'Electronics', 'weight_kg': 2.5, 'product_name': 'Laptop X1'},
            {'year': 2023, 'category': 'Electronics', 'weight_kg': 1.2, 'product_name': 'Tablet Pro'},
            {'year': 2022, 'category': 'Books', 'weight_kg': 1.0, 'product_name': 'Novel BestSeller'},
            {'year': 2022, 'category': 'Clothing', 'weight_kg': 0.5, 'product_name': 'T-Shirt Summer'},
            {'year': 2022, 'category': 'Electronics', 'weight_kg': 3.1, 'product_name': 'Desktop Gamer'},
            {'year': 2021, 'category': 'Books', 'weight_kg': 0.9, 'product_name': 'Science Physics'},
            {'year': 2021, 'category': 'Electronics', 'weight_kg': 2.8, 'product_name': 'Laptop Old'}
        ]

        df = spark.createDataFrame(
            test_data,
            ["year", "category", "weight_kg", "product_name"]
        )

        df.createOrReplaceTempView("products")

        spark.sql(f"""
            CREATE TABLE yt.`{path}`
            USING yt
            OPTIONS (
                sort_columns '["year","category","weight_kg"]',
                sort_orders '["desc","asc","desc"]'
            )
            AS SELECT * FROM products ORDER BY year DESC, category ASC, weight_kg DESC
        """)

    yt_schema = yt_client.get_table_schema(path)

    for column_schema in yt_schema.to_yson_type():
        if column_schema["name"] == "year":
            assert column_schema["sort_order"] == "descending"
        elif column_schema["name"] == "category":
            assert column_schema["sort_order"] == "ascending"
        elif column_schema["name"] == "weight_kg":
            assert column_schema["sort_order"] == "descending"
        elif column_schema["name"] == "product_name":
            assert "sort_order" not in column_schema  # Not sorted column

    result = list(yt_client.read_table(path))
    assert_sequences_equal(result, expected)


def test_list_active_connect_servers_inner_clusters(yt_client, spyt_cluster):
    spark_conf = {"spark.ytsaurus.connect.settings.hash": "some hash"}
    endpoint = start_connect_server_inner_cluster(yt_client, spyt_cluster.discovery_path, spark_conf=spark_conf)
    active_servers = list_active_connect_servers_inner_cluster(yt_client, spyt_cluster.discovery_path)
    assert len(active_servers) == 1
    assert active_servers[0]["endpoint"] == endpoint
    assert active_servers[0]["settingsHash"] == "some hash"
    assert active_servers[0]["driverId"] is not None


def test_string_as_binary(yt_client, tmp_dir, spark_connect_session_factory):
    path = f"{tmp_dir}/table_with_strings"
    yt_client.create("table", path, attributes={"schema": [
        {"name": "id", "type": "int64"},
        {"name": "value", "type": "string"}
    ]})
    rows = [{"id": id, "value": f"value {id}"} for id in range(1, 5)]
    yt_client.write_table(path, rows)

    spark_conf = {"spark.ytsaurus.arrow.stringToBinary": "true"}
    with spark_connect_session_factory(spark_conf=spark_conf) as spark:
        df = spark.read.yt(path)
        assert type(df.collect()[0]["value"]) == bytes


def test_python_udf(yt_client, tmp_dir, spark_connect_session_factory):
    path_in = f"{tmp_dir}/table_with_strings"
    path_out = f"{tmp_dir}/table_with_hashes"

    yt_client.create("table", path_in, attributes={"schema": [
        {"name": "id", "type": "int64"},
        {"name": "value", "type": "string"}
    ]})
    rows = [{"id": id, "value": f"value {id}"} for id in range(1, 10)]
    yt_client.write_table(path_in, rows)

    reverse_udf = f.udf(lambda x: x[::-1], StringType())
    with spark_connect_session_factory() as spark:
        df = spark.read.yt(path_in)
        df.withColumn("v_reversed", reverse_udf("value")).drop("value").write.yt(path_out)

    expected = [{"id": id, "v_reversed": f"value {id}"[::-1]} for id in range(1, 10)]
    actual = [{k: v for k, v in row.items()} for row in yt_client.read_table(path_out)]
    assert_items_equal(actual, expected)


def test_uint64_deserialization(yt_client, tmp_dir, spark_connect_session_factory):
    table_path = f"{tmp_dir}/table_with_uint64"
    yt_client.create("table", table_path, attributes={"schema": [
        {"name": "id", "type": "uint64"},
        {"name": "value", "type": "string"}
    ]})
    rows = [
        {"id": 1, "value": "value 1"},
        {"id": 2, "value": "value 2"},
        {"id": 3, "value": "value 3"},
        {"id": 9223372036854775816, "value": "value 4"},
        {"id": 9223372036854775813, "value": "value 5"},
        {"id": 18446744073709551615, "value": "value 6"},
    ]
    yt_client.write_table(table_path, rows)

    expected = [1, 2, 3, 9223372036854775816, 9223372036854775813, 18446744073709551615]

    with spark_connect_session_factory() as spark:
        df = spark.read.yt(table_path)

        collected = [row.id for row in df.collect()]
        assert_items_equal(collected, expected)

        collected_explicit_cast = [row.id for row in df.select(f.col("id").cast(UInt64Type())).collect()]
        assert_items_equal(collected_explicit_cast, expected)

        pandas_list = df.toPandas()["id"].tolist()
        assert_items_equal(pandas_list, expected)


@pytest.mark.parametrize("commit", [False, True])
def test_session_transactions_on_reused_server(yt_client, tmp_dir, commit):
    title = f"Transaction test {tmp_dir.rsplit('/', 1)[-1]}"
    transactions = []

    def abort_pending_transaction(transaction):
        if transaction in transactions:
            yt_client.abort_transaction(transaction)

    with ExitStack() as cleanup:
        operation = start_connect_server(yt_client, reuse_existing=True, num_executors=1, title=title)
        cleanup.callback(yt_client.complete_operation, operation.id)
        endpoint = wait_for_spark_connect_endpoint(yt_client, operation.id)
        first = SparkSession.builder.remote(f"sc://{endpoint}").create()
        cleanup.callback(first.stop)
        second = SparkSession.builder.remote(f"sc://{endpoint}").create()
        cleanup.callback(second.stop)
        first_transaction = yt_client.start_transaction(timeout=120000)
        transactions.append(first_transaction)
        cleanup.callback(abort_pending_transaction, first_transaction)
        second_transaction = yt_client.start_transaction(timeout=120000)
        transactions.append(second_transaction)
        cleanup.callback(abort_pending_transaction, second_transaction)
        first.conf.set("spark.datasource.yt.transaction", first_transaction)
        first.conf.set("spark.datasource.yt.write_transaction", first_transaction)
        second.conf.set("spark.datasource.yt.transaction", second_transaction)
        second.conf.set("spark.datasource.yt.write_transaction", second_transaction)
        first_path, second_path = f"{tmp_dir}/first", f"{tmp_dir}/second"
        first.range(3).write.yt(first_path)
        second.range(5).write.yt(second_path)
        assert first.read.yt(first_path).count() == 3
        assert second.read.yt(second_path).count() == 5
        assert not yt_client.exists(first_path)
        assert not yt_client.exists(second_path)
        first.stop()
        assert yt_client.exists(f"//sys/transactions/{first_transaction}")
        if commit:
            yt_client.commit_transaction(first_transaction)
        else:
            yt_client.abort_transaction(first_transaction)
        transactions.remove(first_transaction)
        assert yt_client.exists(first_path) == commit
        assert not yt_client.exists(second_path)
        yt_client.commit_transaction(second_transaction)
        transactions.remove(second_transaction)
        assert len(list(yt_client.read_table(second_path))) == 5
        reused = start_connect_server(yt_client, reuse_existing=True, num_executors=1, title=title)
        assert reused.id == operation.id
        fresh = SparkSession.builder.remote(f"sc://{endpoint}").create()
        cleanup.callback(fresh.stop)
        assert fresh.conf.get("spark.datasource.yt.transaction", "") == ""
        assert fresh.conf.get("spark.datasource.yt.write_transaction", "") == ""
        assert fresh.read.yt(second_path).count() == 5
