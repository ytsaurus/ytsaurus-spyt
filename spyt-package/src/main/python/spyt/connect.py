import requests

import hashlib
import os
import socket
import sys
import time
from copy import copy
from functools import reduce
from typing import List, Optional
from spyt.dependency_utils import require_yt_client
from spyt.enabler import SpytEnablers

require_yt_client()

from yt.wrapper.errors import YtError  # noqa: E402
from yt.wrapper.file_commands import upload_file_to_cache  # noqa: E402
from yt.wrapper.http_helpers import get_token, get_user_name  # noqa: E402
from yt.wrapper.operation_commands import Operation, OperationState  # noqa: E402
from yt.wrapper.run_operation_commands import run_operation  # noqa: E402
import yt.yson as yson  # noqa: E402
from .conf import merge_plugin_spark_conf, read_global_conf, read_plugin_conf, read_remote_conf, \
    spark_version as default_spark_version  # noqa: E402
from .spec import build_spark_connect_server_spec, CommonConnectParams  # noqa: E402
from .task_proxy import TaskProxyInfo  # noqa: E402
from .utils import parse_bool, SparkDiscovery  # noqa: E402
from .version import __scala_version__ as default_spyt_version  # noqa: E402


def _validate_operation_parameters(spark_conf: dict, key: str):
    params = spark_conf.get(key)
    if not params:
        return
    if isinstance(params, str):
        params = params.encode("utf-8")
    if isinstance(params, bytes):
        try:
            params = yson.loads(params)
        except yson.YsonError:
            # YSON errors include the input, which may contain credentials.
            raise ValueError(f"Invalid YSON in {key}.") from None
    if not isinstance(params, dict):
        raise ValueError(f"{key} must be a YSON map.")
    if "secure_vault" in params:
        raise ValueError(f"secure_vault in {key} would be exposed in spark-submit arguments. "
                         "Pass tvm_secret or docker_auth directly to start_connect_server.")


def _connect_server_settings_hash(settings: dict) -> str:
    serialized_settings = yson.dumps(settings, yson_format="binary", sort_keys=True)
    return hashlib.sha256(serialized_settings).hexdigest()


def _find_existing_connect_server(client, user: str, title: str, settings_hash: str):
    operations = client.list_operations(
        user=user,
        state="running",
        filter=title,
        attributes=["id", "type", "runtime_parameters"],
    )["operations"]
    for operation in operations:
        annotations = operation.get("runtime_parameters", {}).get("annotations", {})
        if annotations.get("settings_hash") == settings_hash:
            return Operation(operation["id"], type=operation.get("type"), client=client)
    return None


def start_connect_server(client, enablers: SpytEnablers = None, prefer_ipv6: bool = False,
                         pool: str = None, java_home: str = None, operation_alias: str = None, title: str = None,
                         python_executable: str = None, self_upload: bool = False, reuse_existing: bool = False,
                         fail_on_job_restart: bool = False, spyt_version: str = None,
                         spark_version: str = None, files: Optional[List[str]] = None,
                         jars: Optional[List[str]] = None, driver_memory_overhead: str = "1G",
                         plugins: Optional[List[str]] = None, docker_image: Optional[str] = None,
                         docker_auth: Optional[dict] = None, enable_task_proxy: bool = True,
                         issue_temporary_token: bool = True, tvm_secret: Optional[str] = None, **kwargs):
    """Start a Connect server, defaulting to the installed SPYT and PySpark versions.

    files and jars accept YT paths (//...) or yt:/// URIs without commas for spark-submit.
    plugins lists SPYT plugin roots whose conf documents provide file_paths and spark_conf defaults.
    Plugin JVM options and classpaths extend explicit spark_conf settings; other explicit settings override defaults.
    Plugins are applied in the supplied order: later scalar defaults win and appended values retain that order.
    docker_image sets the image for the Connect server and its executors, overriding
    spark.ytsaurus.docker.image in spark_conf.
    docker_auth supplies username and password through the YTsaurus secure vault.
    For driver and executor logs, set spark.ytsaurus.logs.export.enabled and spark.ytsaurus.monium.tvm.clientId
    in spark_conf and pass tvm_secret separately. The driver forwards it to the executor operation's secure vault.
    Start a new server after rotating tvm_secret. Server reuse only checks whether a secret was supplied.
    For application metrics, set spark.ytsaurus.metrics.enabled and spark.metrics.conf.*.sink.solomon.app_alias.
    Set issue_temporary_token to False to pass the client token through the YTsaurus secure vault.
    enable_task_proxy publishes the Spark UI through the task proxy when installed.
    With the embedded RPC proxy enabled, driver_memory_overhead
    reserves an additional 1G by default in YT, without increasing the JVM heap.
    """
    spyt_version = spyt_version if spyt_version is not None else default_spyt_version
    spark_version = spark_version if spark_version is not None else default_spark_version
    for option, paths in [("files", files), ("jars", jars)]:
        for path in paths or []:
            if "," in path:
                raise ValueError(f"{option} path {path!r} contains a comma, which spark-submit "
                                 "uses to separate paths")
    files = [f"yt:/{path}" if path.startswith("//") else path for path in files or []]
    jars = [f"yt:/{path}" if path.startswith("//") else path for path in jars or []]
    params = CommonConnectParams(driver_memory_overhead=driver_memory_overhead, **kwargs)
    params.spark_conf = params.spark_conf.copy()
    global_conf = read_global_conf(client=client)
    version_config = read_remote_conf(global_conf, spyt_version, client)
    java_home = java_home or version_config.get('default_cluster_java_home')
    plugin_files = []
    plugin_spark_conf = {}
    for plugin in plugins or []:
        plugin_conf = read_plugin_conf(version_config, plugin, client=client)
        plugin_files.extend(plugin_conf.get("file_paths", []))
        plugin_spark_conf = merge_plugin_spark_conf(plugin_spark_conf, plugin_conf.get("spark_conf", {}))
    params.spark_conf = merge_plugin_spark_conf(params.spark_conf, plugin_spark_conf, params.spark_conf)
    for task in ("driver", "executor"):
        _validate_operation_parameters(params.spark_conf, f"spark.ytsaurus.{task}.operation.parameters")
    if docker_image is not None:
        params.spark_conf["spark.ytsaurus.docker.image"] = docker_image
    extra_files = []

    if self_upload:
        cached_binary = upload_file_to_cache(sys.executable, client=client)
        binary_file_name = os.path.basename(sys.executable)
        extra_files.append(yson.to_yson_type(cached_binary, attributes={
            "executable": True,
            "file_name": binary_file_name,
        }))
        params.spark_conf["spark.ytsaurus.isPythonBinary"] = "true"
        params.spark_conf["spark.ytsaurus.python.binary.file"] = binary_file_name
    else:
        python_executable = python_executable or f"python{sys.version_info.major}.{sys.version_info.minor}"
        params.spark_conf["spark.ytsaurus.python.executable"] = python_executable

    if enablers is None:
        enable_squashfs = parse_bool(params.spark_conf.get(SpytEnablers.SQUASHFS_KEY))
        enablers = SpytEnablers(enable_squashfs=enable_squashfs, enable_yt_metrics=False)
    else:
        enablers = copy(enablers)
    if SpytEnablers.YT_LOGS_KEY in params.spark_conf:
        enablers.enable_monium_logs_export = parse_bool(str(params.spark_conf[SpytEnablers.YT_LOGS_KEY]))
    if SpytEnablers.YT_METRICS_KEY in params.spark_conf:
        enablers.enable_yt_metrics = parse_bool(str(params.spark_conf[SpytEnablers.YT_METRICS_KEY]))
    enablers.apply_config(version_config)

    user = get_user_name(client=client)
    title = title or f"Spark connect driver for {user}"
    task_proxy_base_domain = None
    if (enable_task_proxy and parse_bool(params.spark_conf.get("spark.ui.enabled", "true"))
            and client.exists(TaskProxyInfo.CONFIG)):
        task_proxy_base_domain = TaskProxyInfo.get_base_domain(client)
        if title.startswith("Spark driver for"):
            title = title.replace("Spark driver for", "Spark driver", 1)

    settings = {
        "enablers": vars(enablers),
        "extra_files": extra_files,
        "fail_on_job_restart": fail_on_job_restart,
        "files": sorted(files),
        "java_home": java_home,
        "jars": sorted(jars),
        "operation_alias": operation_alias,
        "params": vars(params),
        "plugin_files": sorted(plugin_files),
        "plugins": sorted(plugins or []),
        "pool": pool,
        "prefer_ipv6": prefer_ipv6,
        "python_executable": python_executable,
        "self_upload": self_upload,
        "spark_version": spark_version,
        "spyt_version": spyt_version,
        "title": title,
        "user": user,
    }
    if not issue_temporary_token:
        settings["issue_temporary_token"] = False
    if enablers.enable_monium_logs_export:
        settings["has_tvm_secret"] = bool(tvm_secret)
    if docker_image is not None:
        settings["docker_image"] = docker_image
    if task_proxy_base_domain is not None:
        settings["task_proxy_base_domain"] = task_proxy_base_domain
    settings_hash = _connect_server_settings_hash(settings)
    if reuse_existing:
        operation = _find_existing_connect_server(client, user, title, settings_hash)
        if operation:
            return operation

    spec = build_spark_connect_server_spec(client, version_config, enablers, java_home,
                                           prefer_ipv6, pool, operation_alias, title, extra_files + plugin_files,
                                           params, settings_hash, fail_on_job_restart,
                                           spark_version=spark_version, files=files, jars=jars,
                                           docker_image=docker_image, docker_auth=docker_auth,
                                           task_proxy_base_domain=task_proxy_base_domain,
                                           issue_temporary_token=issue_temporary_token, tvm_secret=tvm_secret)
    return run_operation(spec, sync=False, client=client)


def _is_spark_connect_endpoint_reachable(endpoint: str, timeout: float) -> bool:
    try:
        host, port = endpoint.rsplit(":", 1)
        if host.startswith("[") and host.endswith("]"):
            host = host[1:-1]
        with socket.create_connection((host, int(port)), timeout=timeout):
            return True
    except (OSError, ValueError):
        return False


def wait_for_spark_connect_endpoint(client, operation_id: str, timeout: int = 60):
    spark_connect_endpoint = None
    deadline = time.monotonic() + timeout
    while (remaining_timeout := deadline - time.monotonic()) > 0:
        operation = client.get_operation(operation_id)
        state = OperationState(operation["state"])
        if state.is_unsuccessfully_finished():
            error = YtError.from_dict(operation["result"]["error"])
            raise RuntimeError(f"Operation {operation_id} {state}") from error
        spark_connect_endpoint = (reduce(lambda map, key: map[key] if map and key in map else None,
                                         ['runtime_parameters', 'annotations', 'spark_connect_endpoint'],
                                         operation))
        if spark_connect_endpoint and _is_spark_connect_endpoint_reachable(
                str(spark_connect_endpoint), min(1, remaining_timeout)):
            return str(spark_connect_endpoint)
        time.sleep(min(1, max(0, deadline - time.monotonic())))
    if spark_connect_endpoint:
        raise TimeoutError(
            f"Spark connect endpoint {spark_connect_endpoint} is not reachable in {timeout} seconds"
        )
    raise TimeoutError(f"Spark connect endpoint not found in {timeout} seconds")


def _spyt_connect_server_inner_cluster_endpoint(client, discovery_path: str):
    discovery = SparkDiscovery(discovery_path=discovery_path)
    master_rest_endpoint = SparkDiscovery.getOption(discovery.master_rest(), client=client)
    return f"http://{master_rest_endpoint}/v1/submissions/spytConnectServer"


def start_connect_server_inner_cluster(client, discovery_path: str, timeout_sec: float = 120.0, **kwargs):
    """Start a Connect server with an HTTP request timeout in seconds."""
    params = CommonConnectParams(**kwargs)
    user = get_user_name(client=client)
    token = get_token(client=client)
    spark_conf = {}
    spark_conf |= params.spark_conf
    spark_conf |= {
        "spark.hadoop.yt.user": user,
        "spark.hadoop.yt.token": token,
        "spark.app.name": f"Spyt connect server for {user}",
    }

    request_body = {
        "action": "StartConnectServerRequest",
        "driverMemory": params.driver_memory,
        "numExecutors": params.num_executors,
        "executorCores": params.executor_cores,
        "executorMemory": params.executor_memory,
        "grpcPortStart": params.grpc_port_start,
        "sparkConf": spark_conf
    }

    result = requests.post(_spyt_connect_server_inner_cluster_endpoint(client, discovery_path),
                           json=request_body, timeout=timeout_sec)
    result.raise_for_status()
    return result.json()["endpoint"]


def list_active_connect_servers_inner_cluster(client, discovery_path: str, timeout_sec: float = 120.0):
    """List active Connect servers with an HTTP request timeout in seconds."""
    user = get_user_name(client=client)
    result = requests.get(_spyt_connect_server_inner_cluster_endpoint(client, discovery_path),
                          params={"user": user}, timeout=timeout_sec)
    result.raise_for_status()
    return result.json()["apps"]
