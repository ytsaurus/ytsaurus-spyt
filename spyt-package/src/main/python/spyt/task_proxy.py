import re
from typing import Optional

from spyt.dependency_utils import require_yt_client
require_yt_client()

from yt.wrapper import YtClient  # noqa: E402
from yt.wrapper.cypress_commands import get  # noqa: E402
from .enabler import SpytEnablers  # noqa: E402
from .utils import SparkDiscovery, parse_bool  # noqa: E402


class TaskProxyInfo:
    SERVICES = "//sys/task_proxies/services"
    CONFIG = "//sys/task_proxies/config"

    def __init__(self, master_rest: Optional[str] = None, master_ui: Optional[str] = None,
                 history_ui: Optional[str] = None):
        self.master_rest = master_rest
        self.master_ui = master_ui
        self.history_ui = history_ui

    @staticmethod
    def get_base_domain(client: Optional[YtClient]) -> str:
        """Read the task proxy hostname from its Cypress config."""
        read_config = client.get if client is not None else get
        base_domain = read_config(TaskProxyInfo.CONFIG).get("base_domain")
        if not isinstance(base_domain, str) or not re.fullmatch(r"[a-zA-Z0-9.-]+", base_domain):
            raise ValueError(f"Expected a base_domain hostname in {TaskProxyInfo.CONFIG}")
        return base_domain

    @staticmethod
    def master_rest_url(discovery: SparkDiscovery, client: YtClient):
        conf_parameter = discovery.conf().join("spark_conf").join(SpytEnablers.TASK_PROXY_KEY)
        if not client.exists(conf_parameter) or not parse_bool(client.get(conf_parameter)):
            return None
        base_domain = TaskProxyInfo.get_base_domain(client)
        operation_id = SparkDiscovery.get(discovery.operation(), client)
        return f"https://{base_domain}/tasks/id/{operation_id}/master/rest"

    @staticmethod
    def maybe_task_proxy(discovery: SparkDiscovery, client: YtClient):
        if not client.exists(TaskProxyInfo.SERVICES):
            return None
        conf_parameter = discovery.conf().join("spark_conf").join(SpytEnablers.TASK_PROXY_KEY)
        if not client.exists(conf_parameter) or not parse_bool(client.get(conf_parameter)):
            return None
        operation_id = SparkDiscovery.get(discovery.operation(), client)
        services_reader = client.read_table(TaskProxyInfo.SERVICES)
        domains = {}
        for row in services_reader:
            if row["operation_id"] == operation_id:
                domains[f"{row['task_name']}_{row['service']}"] = row["domain"]
        return TaskProxyInfo(**domains)
