import argparse
import json
import logging
import os
import re
import subprocess
from packaging.version import Version
from pyspark import __version__ as spark_version

from spyt.dependency_utils import require_yt_client
require_yt_client()

from yt.wrapper import YPath  # noqa: E402
from yt.wrapper.cypress_commands import list as yt_list, copy as cypress_copy, create, exists  # noqa: E402
from yt.wrapper.errors import YtHttpResponseError  # noqa: E402
from yt.wrapper.file_commands import upload_file_to_cache  # noqa: E402
from yt.wrapper.http_helpers import get_user_name, get_token  # noqa: E402
from yt.wrapper.operation_commands import get_operation_url  # noqa: E402
from yt.yson.convert import yson_to_json  # noqa: E402
from .arcadia import checked_extract_spark, checked_extract_spyt  # noqa: E402

logger = logging.getLogger(__name__)


class SparkCluster(object):
    def __init__(self, master_endpoint, master_web_ui_url, master_web_ui_schemed_url, master_rest_endpoint, operation_id, shs_url,
                 spark_cluster_version, children_operation_ids):
        self.master_endpoint = master_endpoint
        self.master_web_ui_url = master_web_ui_url
        self.master_web_ui_schemed_url = master_web_ui_schemed_url
        self.master_rest_endpoint = master_rest_endpoint
        self.operation_id = operation_id
        self.shs_url = shs_url
        self.spark_cluster_version = spark_cluster_version
        self.children_operation_ids = children_operation_ids

    def master_webui(self):
        return self.master_web_ui_schemed_url or "http://{}/".format(self.master_web_ui_url)

    def operation_url(self, client=None):
        return get_operation_url(self.operation_id, client=client)

    def children_operation_urls(self, client=None):
        return [get_operation_url(id, client=client) for id in self.children_operation_ids]


class SparkDiscovery(object):
    def __init__(self, discovery_path=None):
        discovery_path = discovery_path or os.getenv("SPARK_BASE_DISCOVERY_PATH")
        self.base_discovery_path = YPath(discovery_path)

    @staticmethod
    def getAll(path, client=None):
        try:
            return yt_list(path, client=client)
        except YtHttpResponseError as e:
            logging.debug("Failed to get path {}, message: {}".format(path, e.message))
            raise e

    @staticmethod
    def get(path, client=None):
        all = SparkDiscovery.getAll(path, client)
        if not all:
            return None
        else:
            return all[0]

    @staticmethod
    def getOption(path, client=None):
        try:
            return SparkDiscovery.get(path, client)
        except YtHttpResponseError:
            return None

    @staticmethod
    def getOptions(path, client=None):
        try:
            return SparkDiscovery.getAll(path, client)
        except YtHttpResponseError:
            return []

    def create(self, client):
        create("map_node", self.discovery(), recursive=True, ignore_existing=True, client=client)
        create("map_node", self.logs(), recursive=True, ignore_existing=True, client=client)

    def discovery(self):
        return self.base_discovery_path.join("discovery")

    def operation(self):
        return self.discovery().join("operation")

    def children_operations(self):
        return self.discovery().join("children_operations")

    def logs(self):
        return self.base_discovery_path.join("logs")

    def event_log(self):
        return self.logs().join("event_log")

    def event_log_table(self):
        return self.logs().join("event_log_table")

    def worker_log(self):
        return self.logs().join("worker_log")

    def master_spark(self):
        return self.discovery().join("spark_address")

    def master_webui(self):
        return self.discovery().join("webui")

    def master_rest(self):
        return self.discovery().join("rest")

    def shs(self):
        return self.discovery().join("shs")

    def stderr(self):
        return self.logs().join("stderr")

    def spark_cluster_version(self):
        return self.discovery().join("version")

    def set_cluster_version_if_none(self, v, client):
        current = SparkDiscovery.getOption(self.spark_cluster_version(), client=client)
        if current is None:
            create("map_node", self.spark_cluster_version().join(v),
                   recursive=True, ignore_existing=True, client=client)

    def conf(self):
        return self.discovery().join("conf")


class ClusterInfo(object):
    def __init__(self, master, shs, workers, operation, workers_operation, multiop_mode, max_workers_count, user_slots):
        self.master = master
        self.shs = shs
        self.workers = workers
        self.operation = operation
        self.workers_operation = workers_operation
        self.multiop_mode = multiop_mode
        self.max_workers_count = max_workers_count
        self.user_slots = user_slots

    def workers_count(self):
        return len(self.workers)


def cluster_info(yt_client, discovery_path):
    discovery = SparkDiscovery(discovery_path)
    master = SparkDiscovery.getOption(discovery.master_spark())
    shs = SparkDiscovery.getOption(discovery.shs())
    operation = SparkDiscovery.getOption(discovery.operation())
    children = SparkDiscovery.getOptions(discovery.children_operations())
    if not children:
        worker_operation = operation
        multiop_mode = False
    else:
        worker_operation = children[0]
        multiop_mode = True
    yson_jobs = yt_client.list_jobs(worker_operation, job_state="running")
    jobs = yson_to_json(yson_jobs)['jobs']
    op = yson_to_json(yt_client.get_operation(worker_operation))
    resource_limits = op['runtime_parameters']['scheduling_options_per_pool_tree']['physical']['resource_limits']
    if 'user_slots' in resource_limits:
        user_slots = resource_limits['user_slots']
    else:
        user_slots = -1
    max_job_count = op['spec']['tasks']['workers']['job_count']

    def host(addr):
        h, _ = addr.split(':')
        return h

    workers = [j['address'] for j in jobs
               if 'address' in j and host(j['address']) != host(master) and host(j['address']) != host(shs)]
    return ClusterInfo(master, shs, workers, operation, worker_operation, multiop_mode, max_job_count, user_slots)


def parse_memory(memory):
    if isinstance(memory, int):
        return memory
    if memory is None:
        return None
    units = {"gb": 1024 * 1024 * 1024, "mb": 1024 * 1024, "kb": 1024, "bb": 1, "b": 1}
    m = re.match(r"(\d+)(.*)", memory)
    value = int(m.group(1))
    unit = m.group(2).lower().strip()
    if len(unit) <= 1:
        unit = unit + "b"
    return value * units[unit]


def format_memory(memory_bytes):
    if memory_bytes is None:
        return None
    units = {"gb": 1024 * 1024 * 1024, "mb": 1024 * 1024, "kb": 1024, "bb": 1, "b": 1}
    if memory_bytes % units["gb"] == 0:
        return "{}G".format(memory_bytes // units["gb"])
    if memory_bytes % units["mb"] == 0:
        return "{}M".format(memory_bytes // units["mb"])
    if memory_bytes % units["kb"] == 0:
        return "{}K".format(memory_bytes // units["kb"])
    return "{}B".format(memory_bytes)


def upload_local_files(spark_args, client):
    """Upload local Spark resources to YTsaurus and return rewritten arguments."""
    remote_paths = {}
    new_spark_args = []
    # Matches "FS:/..." path sequence
    local_files_pattern = "[A-Za-z0-9]+:/[^,]+(,[A-Za-z0-9]+:/[^,]+)*"
    for spark_arg in spark_args:
        is_file_list = re.fullmatch(local_files_pattern, spark_arg)
        if not is_file_list:
            new_spark_args.append(spark_arg)
            continue
        file_list = spark_arg.split(",")
        new_file_list = []
        for single_file in file_list:
            if single_file.startswith('local:/'):
                local_file_path = single_file[7:]  # Drops prefix
                if local_file_path not in remote_paths:
                    _, file_extension = os.path.splitext(local_file_path)
                    destination = upload_file_to_cache(local_file_path, client=client)
                    destination_ext = "{}{}".format(destination, file_extension)
                    if file_extension != "":
                        cypress_copy(destination, destination_ext, ignore_existing=True, client=client)
                    else:
                        logger.warning("%s has no extension. Usually such files are unacceptable")
                    logger.info("%s has been uploaded to YT as %s", local_file_path, destination_ext)
                    remote_paths[local_file_path] = "yt:/{}".format(destination_ext)
                new_file_list.append(remote_paths[local_file_path])
            else:
                new_file_list.append(single_file)
        new_spark_arg = ",".join(new_file_list)
        new_spark_args.append(new_spark_arg)
    return new_spark_args


def get_spark_master(discovery, rest, yt_client=None, task_proxy=None):
    master_path = discovery.master_rest() if rest else discovery.master_spark()
    master = SparkDiscovery.get(master_path, client=yt_client)
    if rest and task_proxy and task_proxy.master_rest:
        master = task_proxy.master_rest
    return "spark://{0}".format(master)


def scala_buffer_to_list(buffer):
    return [buffer.apply(i) for i in range(buffer.length())]


def default_user(client=None):
    return os.getenv("YT_USER") or get_user_name(client=client)


def default_token():
    return get_token()


def base_spark_conf(client, discovery):
    yt_proxy = call_get_proxy_address_url(required=True, client=client)
    yt_user = get_user_name(client=client)
    spark_cluster_version = SparkDiscovery.get(discovery.spark_cluster_version(), client=client)
    spark_cluster_conf = discovery.conf()
    conf = {
        "spark.hadoop.yt.proxy": yt_proxy,
        "spark.hadoop.yt.user": yt_user,
        "spark.master.rest.enabled": "true",
        "spark.eventLog.dir": "ytEventLog:/{}".format(discovery.event_log_table()),
        "spark.yt.cluster.version": spark_cluster_version,
        "spark.yt.version": spark_cluster_version,
        "spark.base.discovery.path": discovery.base_discovery_path
    }

    if exists(spark_cluster_conf, client=client):
        conf["spark.yt.cluster.confPath"] = str(spark_cluster_conf)
    return conf


def set_conf(conf, dict_conf):
    if dict_conf is not None:
        for (key, value) in dict_conf.items():
            conf.set(key, value)


def default_discovery_dir(client=None):
    return os.getenv("SPARK_YT_DISCOVERY_DIR") \
        or YPath("//tmp").join(default_user(client=client)).join("spark-tmp")


def default_proxy():
    return os.getenv("YT_PROXY")


def get_default_arg_parser(**kwargs):
    parser = argparse.ArgumentParser(**kwargs)
    parser.add_argument("--id", required=False)
    parser.add_argument("--discovery-path", required=False)
    parser.add_argument("--discovery-dir", required=False)
    parser.add_argument("--proxy", required=False, default=default_proxy())
    return parser


def parse_args(parser=None, parser_arguments=None, raw_args=None, client=None):
    parser_arguments = parser_arguments or {}
    parser = parser or get_default_arg_parser(**parser_arguments)
    args, unknown_args = parser.parse_known_args(args=raw_args)
    args.discovery_path = args.discovery_path or args.discovery_dir or default_discovery_dir(client=client)
    return args, unknown_args


def show_unspecified_args(unknown_args):
    if unknown_args:
        print("Unspecified arguments are ignored: %s" % ', '.join(unknown_arg.split('=')[0] for unknown_arg in unknown_args))


# backward compatibility
def tuple(element_types):
    from .types import tuple_type
    return tuple_type(element_types)


def get_spyt_home():
    spyt_home = checked_extract_spyt()
    if spyt_home is not None:
        return spyt_home
    import spyt
    return spyt.__path__[0]


# COMPAT(alex-shishkin): Remove when nobody use this instead of get_spark_home
def spark_home():
    return get_spark_home()


def get_spark_home():
    spark_home = os.environ.get("SPARK_HOME")
    if spark_home is not None:
        return spark_home
    spark_home = checked_extract_spark()
    if spark_home is not None:
        return spark_home
    try:
        spark_home = subprocess.check_output("find_spark_home.py").strip().decode("utf-8")
        return spark_home
    except Exception:
        raise RuntimeError("Unable to find SPARK_HOME automatically from {}".format(os.path.realpath(__file__)))


def get_scala_version():
    if spark_version.startswith("4."):
        return "2.13"
    jars = os.listdir(os.path.join(get_spark_home(), 'jars'))
    spark_core = next(filter(lambda name: name.startswith("spark-core"), jars))
    return spark_core.replace("spark-core_", "")[:4]


def call_get_proxy_address_url(**kwargs):
    # COMPAT(atokarew): replace this with get_proxy_address_url when compatibility with python wrapper <= 0.13.4 and spark cluster >= 1.73.0 is not important.
    import yt.wrapper.http_helpers

    if hasattr(yt.wrapper.http_helpers, 'get_proxy_address_url'):
        result = yt.wrapper.http_helpers.get_proxy_address_url(**kwargs)
    else:
        result = yt.wrapper.http_helpers.get_proxy_url(**kwargs)
    if result.startswith('http://'):
        result = result[7:]
    return result


def parse_bool(flag):
    return flag is not None and flag.lower() == 'true'


def _add_conf(spark_conf, spark_args):
    if spark_conf:
        for k, v in spark_conf.items():
            spark_args.append("--conf")
            spark_args.append("{}={}".format(k, v))


def check_spark_version(less_than=None, greater_than_or_equal=None):
    result = True
    current_version = Version(spark_version)
    if less_than:
        result = result and current_version < Version(less_than)
    if greater_than_or_equal:
        result = result and current_version >= Version(greater_than_or_equal)
    return result


def get_spyt_conf_dir():
    return os.path.join(get_spyt_home(), "conf")


def create_base_spark_env(spark_home):
    spark_env = os.environ.copy()
    spark_env["SPARK_CONF_DIR"] = get_spyt_conf_dir()
    if spark_home:
        spark_env["SPARK_HOME"] = spark_home
    return spark_env


def register_columnar_function(spark, name, provider, options=None):
    """Register a companion JAR provider as a session-local SQL function.

    Upload the JAR and its native libraries before registration. Spark Connect
    supports ``spark.addArtifact(jar)`` and ``spark.addArtifact(library, file=True)``.
    The provider must implement SPYT's ColumnarFunctionProvider Java interface.
    Option keys and values must be strings; library options should contain only
    the distributed artifact filename.
    """
    if not isinstance(name, str) or not name:
        raise ValueError("name must be a nonempty string")
    if not isinstance(provider, str) or not provider:
        raise ValueError("provider must be a nonempty class name")
    options = {} if options is None else options
    if not isinstance(options, dict) or any(
        not isinstance(key, str) or not isinstance(value, str)
        for key, value in options.items()
    ):
        raise ValueError("options must be a dictionary with string keys and values")
    identifier = "`" + name.replace("`", "``") + "`"
    provider_literal = "'" + provider.replace("'", "''") + "'"
    options_literal = "'" + json.dumps(options).replace("'", "''") + "'"
    spark.sql(
        f"REGISTER COLUMNAR FUNCTION {identifier} AS {provider_literal} OPTIONS {options_literal}"
    ).collect()
