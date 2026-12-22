import argparse
import json
import logging
import os
import re
import time
from dataclasses import dataclass, replace
from datetime import timedelta
from urllib.parse import unquote, urlsplit

import requests
from requests.exceptions import ConnectionError, HTTPError, RequestException, Timeout
from pyspark import __version__ as pyspark_version
from yt.wrapper import YtClient
from yt.wrapper.common import SECRET_PREFIXES_RE
from yt.wrapper.http_helpers import get_token, get_user_name

from .task_proxy import TaskProxyInfo
from .utils import SparkDiscovery, call_get_proxy_address_url, parse_bool, upload_local_files
from ._submit_common import SubmissionStatus, ApplicationStatus, _retry_with_backoff


logger = logging.getLogger(__name__)


class RetryConfig(object):
    def __init__(self, enable_retry=True, retry_limit=10, retry_interval=timedelta(minutes=1)):
        self.enable_retry = enable_retry
        self.retry_limit = retry_limit
        self.retry_interval = retry_interval


@dataclass(frozen=True)
class RestClusterEndpoints:
    master_host_port: str
    rest_host_port: str
    version: str
    scheme: str = "http"
    task_proxy_url: str = None

    @property
    def rest_base_url(self) -> str:
        return self.task_proxy_url or "{}://{}".format(self.scheme, self.rest_host_port)

    @staticmethod
    def discover(discovery_path, yt_client, scheme="http"):
        discovery = SparkDiscovery(discovery_path=discovery_path)
        lookups = [
            (discovery.master_spark(), "Spark master address"),
            (discovery.master_rest(), "Spark REST address"),
            (discovery.spark_cluster_version(), "Cluster version"),
        ]
        values = []
        for path, label in lookups:
            v = SparkDiscovery.get(path, client=yt_client)
            if v is None:
                raise RuntimeError("{} not found under {}.".format(label, path))
            values.append(v)
        return RestClusterEndpoints(*values, scheme=scheme)


class SparkRestClient:
    def __init__(self,
                 endpoints,
                 extra_headers=None,
                 session=None,
                 timeout_sec=30.0):
        self.endpoints = endpoints
        self.extra_headers = dict(extra_headers or {})
        self.session = session or requests.Session()
        self.timeout = timeout_sec

    def _rest_url(self, path):
        return "{}/v1/submissions/{}".format(self.endpoints.rest_base_url, path)

    SECRET_KEY_RE = re.compile(
        r'("?[^"\s]*(?:token|secret|password)[^"\s]*"?\s*[:=]\s*"?)([^",\s)}]+)',
        re.IGNORECASE,
    )

    @classmethod
    def _redact_secrets(cls, text):
        if not text:
            return text
        text = cls.SECRET_KEY_RE.sub(r'\1***', text)
        for pattern in SECRET_PREFIXES_RE:
            text = pattern.sub('***', text)
        return text

    def _request(self, method, url, json=None, extra_headers=None):
        headers = {**self.extra_headers, **(extra_headers or {})}
        response = self.session.request(
            method, url, json=json, headers=headers, timeout=self.timeout,
            allow_redirects=self.endpoints.task_proxy_url is None,
        )
        if self.endpoints.task_proxy_url and 300 <= response.status_code < 400:
            raise HTTPError(f"Unexpected redirect from task proxy: HTTP {response.status_code}", response=response)
        if not response.ok:
            logger.error("REST %s %s failed %s: %s", method, self._redact_secrets(url), response.status_code,
                         self._redact_secrets(response.text))
        response.raise_for_status()
        return response.json()

    def submit(self, request_body):
        return self._request("POST", self._rest_url("submit"), json=request_body,
                             extra_headers={"Content-Type": "application/json"})

    def status(self, submission_id):
        return self._request("GET", self._rest_url("status/" + submission_id))

    def kill(self, submission_id):
        return self._request("POST", self._rest_url("kill/" + submission_id))

    def app_id(self, submission_id):
        return self._request("GET", self._rest_url("getAppId/" + submission_id))

    def app_status(self, application_id):
        return self._request("GET", self._rest_url("getAppStatus/" + application_id))

    def all_drivers(self):
        return self._request("GET", self._rest_url("status")).get("statuses", [])


def _is_final_driver_state(state_name):
    if state_name is None:
        return False
    try:
        return SubmissionStatus.is_final(SubmissionStatus.from_string(state_name))
    except StopIteration:
        return False


def _is_discovery_error(e):
    return isinstance(e, (ConnectionError, Timeout))


class _SubmitRejectedError(RuntimeError):
    pass


class SparkSubmissionClient(object):
    def __init__(self, gateway=None, proxy=None, discovery_path=None,
                 user=None, token=None, timeout_sec=30.0, yt_client=None, task_proxy_url=None):
        """Create a submission client with an HTTP request timeout in seconds."""
        if proxy is None or discovery_path is None:
            raise TypeError("proxy and discovery_path are required")
        if gateway is not None:
            import warnings
            warnings.warn(
                "SparkSubmissionClient `gateway` parameter is deprecated and ignored "
                "(REST-based submit no longer requires a JVM gateway). "
                "Use SparkSubmissionClient.create(proxy=..., discovery_path=..., user=..., token=...) instead.",
                DeprecationWarning,
                stacklevel=2,
            )
        self._proxy = proxy
        self._discovery_path = discovery_path
        self._user = user
        self._token = token
        self._timeout_sec = timeout_sec
        self._yt_client = yt_client if yt_client is not None else YtClient(proxy=self._proxy, token=self._token)
        self._task_proxy_url = task_proxy_url
        self._rest_cache = None

    @classmethod
    def create(cls, proxy, discovery_path, user=None, token=None, timeout_sec=30.0):
        return cls(gateway=None, proxy=proxy, discovery_path=discovery_path,
                   user=user, token=token, timeout_sec=timeout_sec)

    def new_launcher(self):
        return SparkLauncher()

    def submit(self, launcher, retry_config=None):
        if retry_config is None:
            retry_config = RetryConfig()
        if not launcher.app_resource:
            raise ValueError("launcher.set_app_resource(...) must be called before submit()")

        def _attempt():
            try:
                return self._do_submit_attempt(launcher)
            except HTTPError as e:
                resp = e.response
                if resp is not None and 400 <= resp.status_code < 500:
                    raise _SubmitRejectedError(
                        "Submission rejected by master (status {}): {}".format(
                            resp.status_code, SparkRestClient._redact_secrets(resp.text))
                    ) from None
                raise

        def _on_retry(attempt, e, delay):
            logger.warning("Submit attempt %d failed: %s; retrying in %ss",
                           attempt, SparkRestClient._redact_secrets(str(e)), delay)
            if _is_discovery_error(e):
                self._force_cluster_update()

        max_attempts = retry_config.retry_limit + 1 if retry_config.enable_retry else 1
        interval_sec = retry_config.retry_interval.total_seconds()
        try:
            return _retry_with_backoff(
                _attempt,
                max_attempts=max_attempts,
                base_delay_sec=interval_sec,
                max_delay_sec=interval_sec,
                classify_transient=lambda e: not isinstance(e, _SubmitRejectedError),
                on_retry=_on_retry,
            )
        except _SubmitRejectedError as e:
            raise RuntimeError(SparkRestClient._redact_secrets(str(e))) from None
        except Exception as e:
            reason = SparkRestClient._redact_secrets(f"{type(e).__name__}: {e}")
            if not retry_config.enable_retry:
                raise RuntimeError(f"Failed to submit job and retry is disabled: {reason}") from None
            raise RuntimeError(
                f"Failed to submit job and retry limit {retry_config.retry_limit} exceeded: {reason}"
            ) from None

    def kill(self, submission_id):
        try:
            body = self._rest.kill(submission_id)
        except HTTPError as e:
            if e.response is not None and e.response.status_code == 404:
                return False
            raise
        except (ConnectionError, Timeout):
            self._force_cluster_update()
            raise
        return bool(body.get("success"))

    def _driver_ids_where(self, predicate, log_warning=False):
        return [d["driverId"] for d in self._safe_all_drivers(log_warning=log_warning)
                if predicate(d)]

    def get_active_drivers(self):
        return self._driver_ids_where(lambda d: not _is_final_driver_state(d.get("status")))

    def get_completed_drivers(self):
        return self._driver_ids_where(lambda d: _is_final_driver_state(d.get("status")))

    def get_all_drivers(self):
        return self._driver_ids_where(lambda d: True, log_warning=True)

    def get_status(self, submission_id):
        try:
            body = self._rest.status(submission_id)
        except (RequestException, ValueError) as e:
            logger.warning("Failed to get status of submission %s: %s",
                           submission_id, SparkRestClient._redact_secrets(str(e)))
            if _is_discovery_error(e):
                self._force_cluster_update()
            return SubmissionStatus.UNDEFINED
        if not body.get("success"):
            return SubmissionStatus.UNKNOWN
        state_name = body.get("driverState")
        try:
            return SubmissionStatus.from_string(state_name)
        except StopIteration:
            logger.warning("Unknown driver state %r returned by master for %s",
                           SparkRestClient._redact_secrets(str(state_name)), submission_id)
            return SubmissionStatus.UNKNOWN

    def get_app_status(self, submission_id):
        try:
            id_body = self._rest.app_id(submission_id)
            if not id_body.get("success"):
                return ApplicationStatus.UNKNOWN
            app_id = id_body.get("appId")
            if not app_id:
                return ApplicationStatus.UNKNOWN
            st_body = self._rest.app_status(app_id)
        except (RequestException, ValueError) as e:
            logger.warning("Failed to get app status of submission %s: %s",
                           submission_id, SparkRestClient._redact_secrets(str(e)))
            if _is_discovery_error(e):
                self._force_cluster_update()
            return ApplicationStatus.UNDEFINED
        if not st_body.get("success"):
            return ApplicationStatus.UNKNOWN
        state_name = st_body.get("appState")
        try:
            return ApplicationStatus.from_string(state_name)
        except StopIteration:
            logger.warning("Unknown application state %r returned by master for %s",
                           SparkRestClient._redact_secrets(str(state_name)), submission_id)
            return ApplicationStatus.UNKNOWN

    def wait_final(self, app_id, ping_period=5, max_undefined_in_a_row=12):
        logger.debug("Waiting app %s finishing", app_id)
        status = self.get_status(app_id)
        undefined_streak = 0
        while not SubmissionStatus.is_final(status):
            if status is SubmissionStatus.UNDEFINED:
                undefined_streak += 1
                if undefined_streak >= max_undefined_in_a_row:
                    raise RuntimeError(
                        "Cluster status unavailable for {} consecutive polls (~{}s)".format(
                            undefined_streak, undefined_streak * ping_period))
            else:
                undefined_streak = 0
            time.sleep(ping_period)
            status = self.get_status(app_id)
            logger.debug("Current app %s status: %s", app_id, status)
        return status

    def _discover_endpoints(self):
        eps = RestClusterEndpoints.discover(
            discovery_path=self._discovery_path, yt_client=self._yt_client,
        )
        discovery = SparkDiscovery(self._discovery_path)
        task_proxy_url = self._task_proxy_url or TaskProxyInfo.master_rest_url(discovery, self._yt_client)
        headers = {}
        if task_proxy_url:
            token = self._token or get_token(client=self._yt_client)
            if not token:
                raise RuntimeError("A YT token is required to submit through task proxy")
            eps = replace(eps, task_proxy_url=task_proxy_url)
            headers["Authorization"] = f"OAuth {token}"
        self._rest_cache = SparkRestClient(eps, extra_headers=headers, timeout_sec=self._timeout_sec)

    @property
    def _rest(self):
        if self._rest_cache is None:
            self._discover_endpoints()
        return self._rest_cache

    def _force_cluster_update(self):
        try:
            self._discover_endpoints()
        except Exception as e:
            logger.warning("Failed to refresh cluster endpoints: %s", SparkRestClient._redact_secrets(str(e)))

    def _do_submit_attempt(self, launcher):
        conf = dict(launcher.conf)

        default_app_name = os.path.basename(launcher.app_resource) or launcher.app_resource
        conf.setdefault("spark.app.name", launcher.app_name or default_app_name)

        for key, items in (("spark.jars", launcher.jars),
                           ("spark.files", launcher.files),
                           ("spark.submit.pyFiles", launcher.py_files)):
            if items:
                existing = [x.strip() for x in conf.get(key, "").split(",") if x.strip()]
                conf[key] = ",".join(existing + items)

        conf["spark.hadoop.yt.proxy"] = self._proxy
        if self._user is not None:
            conf["spark.hadoop.yt.user"] = self._user
        if self._token is not None:
            conf["spark.hadoop.yt.token"] = self._token

        request_body = {
            "action": "SpytSubmitRequest",
            "appResource": launcher.app_resource,
            "mainClass": launcher.main_class,
            "appArgs": list(launcher.app_args),
            "sparkProperties": conf,
            "environmentVariables": dict(launcher.environment),
            "clientSparkVersion": pyspark_version,
        }

        response = self._rest.submit(request_body)
        if not response.get("success"):
            raise _SubmitRejectedError("Submission failed: {}".format(
                SparkRestClient._redact_secrets(json.dumps(response))))
        return response["submissionId"]

    def _safe_all_drivers(self, log_warning=False):
        try:
            return self._rest.all_drivers()
        except Exception as e:
            if log_warning:
                logger.warning("Failed to get list of drivers: %s", SparkRestClient._redact_secrets(str(e)))
            return []


class SparkLauncher(object):
    def __init__(self):
        self.app_resource = None
        self.main_class = None
        self.app_name = None
        self.conf = {}
        self.jars = []
        self.files = []
        self.py_files = []
        self.app_args = []
        self.environment = {}

    def set_app_resource(self, resource: str):
        self.app_resource = resource
        return self

    def set_main_class(self, main_class: str):
        self.main_class = main_class
        return self

    def set_conf(self, key: str, value: str):
        self.conf[key] = str(value)
        return self

    def set_app_name(self, app_name: str):
        self.app_name = app_name
        return self

    def add_app_args(self, *args):
        self.app_args.extend(args)
        return self

    def add_jar(self, jar: str):
        self.jars.append(jar)
        return self

    def add_file(self, file: str):
        self.files.append(file)
        return self

    def add_py_file(self, file: str):
        self.py_files.append(file)
        return self

    def set_spark_conf(self, conf):
        for k, v in conf.items():
            self.set_conf(k, v)
        return self


def _submit_parser():
    parser = argparse.ArgumentParser(prog="spark-submit-yt", add_help=False, allow_abbrev=False)
    parser.add_argument("--deploy-mode", choices=["client", "cluster"])
    parser.add_argument("--conf", "-c", action="append", default=[])
    parser.add_argument("--class", dest="main_class")
    parser.add_argument("--properties-file")
    parser.add_argument("--py-files")
    parser.add_argument("--help", "-h", action="store_true")
    parser.add_argument("--version", action="store_true")
    actions = parser.add_mutually_exclusive_group()
    actions.add_argument("--kill")
    actions.add_argument("--status")
    parser.add_argument("resource", nargs="?")
    parser.add_argument("app_args", nargs=argparse.REMAINDER)
    return parser


def _read_spark_properties(path):
    """Read single-line UTF-8 properties without Java escaping or continuations."""
    properties = {}
    with open(path, encoding="utf-8") as source:
        for number, line in enumerate(source, 1):
            line = line.strip()
            if not line or line.startswith(("#", "!")):
                continue
            if "\\" in line:
                raise ValueError(f"Escapes and continuations are unsupported in properties file {path}:{number}")
            entry = re.fullmatch(r"([^ \t\f=:]+)(?:[ \t\f]*[=:][ \t\f]*|[ \t\f]+)(.*)", line)
            if entry is None:
                raise ValueError(f"Expected a key and value separated by '=', ':' or whitespace in {path}:{number}")
            key, value = entry.groups()
            properties[key] = value
    return properties


def _parse_submit_args(spark_args, python_version=None):
    from .utils import get_spyt_conf_dir

    parser = _submit_parser()
    args, unknown_args = parser.parse_known_args(spark_args)
    # Leave unsupported options to Spark's JVM parser, preserving the original arguments.
    args.requires_jvm = bool(unknown_args)
    if args.requires_jvm or args.help or args.version:
        return args, {}

    conf = {}
    if args.properties_file is None:
        defaults = os.path.join(get_spyt_conf_dir(), "spark-defaults.conf")
        if os.path.isfile(defaults):
            conf.update(_read_spark_properties(defaults))
    else:
        conf.update(_read_spark_properties(args.properties_file))
    if python_version:
        conf["spark.pyspark.python"] = f"python{python_version}"
    for entry in args.conf:
        key, sep, value = entry.partition("=")
        if not sep or not key:
            parser.error("--conf requires a key=value argument")
        conf[key] = value
    conf = {key: value for key, value in conf.items() if key.startswith("spark.")}
    for key, variable in (("spark.submit.deployMode", "DEPLOY_MODE"), ("spark.remote", "SPARK_REMOTE")):
        if variable in os.environ:
            conf.setdefault(key, os.environ[variable])
    if args.deploy_mode:
        conf["spark.submit.deployMode"] = args.deploy_mode
    if args.py_files is not None:
        conf["spark.submit.pyFiles"] = args.py_files
    return args, conf


def _supports_rest_submit(args, conf):
    if args.requires_jvm:
        return False
    if args.help or args.version:
        return True
    # These options require the local JVM or select a different submission endpoint.
    jvm_options = ("spark.master", "spark.remote", "spark.rest.master", "spark.kerberos.principal",
                   "spark.kerberos.keytab", "spark.yarn.principal", "spark.yarn.keytab")
    if any(conf.get(key) for key in jvm_options):
        return False
    if not parse_bool(conf.get("spark.master.rest.enabled", "true")):
        return False
    return bool(args.kill or args.status) or conf.get("spark.submit.deployMode", "client") == "cluster"


def _upload_submit_resources(resource, conf, client):
    keys = ("spark.jars", "spark.files", "spark.submit.pyFiles", "spark.archives")
    resources = [resource] + [conf.get(key, "") for key in keys]
    normalized = []
    fragments = []
    for value in resources:
        paths = []
        aliases = []
        for path in value.split(",") if value else []:
            parsed = urlsplit(path)
            if path.startswith("local:/"):
                local_path = path[len("local:/"):].partition("#")[0]
            elif parsed.scheme in ("", "file", "local") and parsed.netloc in ("", "localhost"):
                local_path = parsed.path
            else:
                paths.append(path)
                aliases.append("")
                continue
            paths.append("local:/" + os.path.abspath(unquote(local_path)))
            aliases.append(parsed.fragment)
        normalized.append(",".join(paths))
        fragments.append(aliases)
    uploaded = upload_local_files(normalized, client)
    rewritten = [",".join(path + ("#" + alias if alias else "")
                          for path, alias in zip(value.split(","), aliases))
                 for value, aliases in zip(uploaded, fragments)]
    for key, value in zip(keys, rewritten[1:]):
        if key in conf:
            conf[key] = value
    return rewritten[0]


def _submission_environment(conf, proxy, user, token):
    version = tuple(int(part) for part in pyspark_version.split(".")[:2])
    excluded = {"SPARK_ENV_LOADED", "SPARK_HOME", "SPARK_CONF_DIR"}
    if version >= (4, 3):
        excluded.update(("SPARK_LOCAL_IP", "SPARK_LOCAL_HOSTNAME"))
    environment = {key: value for key, value in os.environ.items()
                   if key not in excluded and (key.startswith("SPARK_") or
                                               (version < (4, 0) and key.startswith("MESOS_")))}
    environment["SPARK_USER"] = user
    environment["SPARK_YT_PROXY"] = proxy
    if token:
        environment["SPARK_YT_TOKEN"] = token
    environment.update({key.upper().replace(".", "_"): str(value) for key, value in conf.items()
                        if key.startswith(("spark.yt", "spark.hadoop.yt"))})
    return environment


def _write_submission_file(path, text):
    with open(path, "x", encoding="utf-8") as output:
        output.write(text)


def rest_submit(discovery_path, spark_args, python_version, local_files, client, rest_url=None, parsed_args=None):
    args, parsed_conf = parsed_args if parsed_args is not None else _parse_submit_args(spark_args, python_version)
    if args.help:
        _submit_parser().print_help()
        return 0
    if args.version:
        print(f"Spark {pyspark_version}")
        return 0
    if not (args.resource or args.kill or args.status):
        _submit_parser().error("An application resource is required")
    conf = dict(parsed_conf)

    submission_id_file = conf.pop("spark.rest.client.submissionIdFile", None)
    submission_error_file = conf.pop("spark.rest.client.submissionErrorFile", None)
    wait_for_completion = parse_bool(conf.pop("spark.rest.client.awaitTermination.enabled",
                                              conf.pop("spark.standalone.submit.waitAppCompletion", "true")))
    interval = int(conf.pop("spark.rest.client.statusInterval", "5"))
    if interval <= 0:
        raise ValueError("spark.rest.client.statusInterval must be positive")
    submitter = SparkSubmissionClient(
        proxy=call_get_proxy_address_url(required=True, client=client),
        discovery_path=discovery_path,
        user=get_user_name(client=client),
        token=get_token(client=client),
        yt_client=client,
        task_proxy_url=rest_url,
    )
    try:
        if args.kill:
            return 0 if submitter.kill(args.kill) else 1
        if args.status:
            status = submitter.get_status(args.status)
            logger.info("Driver %s has status %s", args.status, status.value)
            return 1 if status in (SubmissionStatus.UNKNOWN, SubmissionStatus.UNDEFINED) else 0
        logger.info("Submitting application through %s",
                    SparkRestClient._redact_secrets(submitter._rest.endpoints.rest_base_url))
        resource = _upload_submit_resources(args.resource, conf, client) if local_files else args.resource
        launcher = (submitter.new_launcher().set_main_class(args.main_class)
                    .set_app_name(conf.get("spark.app.name") or args.main_class)
                    .set_app_resource(resource).set_spark_conf(conf).add_app_args(*args.app_args))
        launcher.environment = _submission_environment(conf, submitter._proxy, submitter._user, submitter._token)
        submission_id = submitter.submit(launcher, RetryConfig(enable_retry=False))
        logger.info("Submitted application as %s", submission_id)
        if submission_id_file:
            _write_submission_file(submission_id_file, submission_id)
        if not wait_for_completion:
            return 0
        status = submitter.wait_final(submission_id, ping_period=interval)
        logger.info("Driver %s finished with status %s", submission_id, status.value)
        if status is not SubmissionStatus.FINISHED and submission_error_file:
            _write_submission_file(submission_error_file, f"Driver {submission_id} finished with status {status.value}")
        return 0 if status is SubmissionStatus.FINISHED else 1
    except Exception as error:
        if submission_error_file:
            _write_submission_file(submission_error_file, SparkRestClient._redact_secrets(str(error)))
        raise
