import logging
from contextlib import contextmanager
from datetime import timedelta
from pathlib import Path
from traceback import format_exception
from types import SimpleNamespace
from unittest.mock import MagicMock, call, patch

import pytest
from requests.exceptions import HTTPError

from spyt.submit import (
    ApplicationStatus,
    RestClusterEndpoints,
    RetryConfig,
    SparkRestClient,
    SparkSubmissionClient,
    SubmissionStatus,
)


@contextmanager
def _patch_discovery(values):
    paths = {"master_spark": "//d/spark_address", "master_rest": "//d/rest",
             "spark_cluster_version": "//d/version"}
    p2v = {paths[k]: values[k] for k in paths}
    with patch("spyt.submit.SparkDiscovery") as cls, \
         patch("spyt.submit.SparkDiscovery.get",
               side_effect=lambda path, client=None: p2v[path]):
        for m, p in paths.items():
            getattr(cls.return_value, m).return_value = p
        yield


class _Resp:
    def __init__(self, b): self._b = b
    ok = True
    def json(self): return self._b
    def raise_for_status(self): return None


def _rest(headers=None):
    session = MagicMock()
    return SparkRestClient(RestClusterEndpoints("m:7077", "m:6066", "2.10.0"),
                           extra_headers=headers, session=session,
                           timeout_sec=5.0), session


def _client(rest_mock=None):
    eps = RestClusterEndpoints(master_host_port="m:7077", rest_host_port="m:6066",
                                version="2.10.0")
    rest = rest_mock or MagicMock()
    rest.endpoints = eps
    with patch("spyt.submit.YtClient", return_value=MagicMock()):
        client = SparkSubmissionClient(gateway=None, proxy="test-proxy",
                                       discovery_path="//disc", user="alice", token="t0k")
    client._rest_cache = rest
    return client, rest


def _stub_submit_env(monkeypatch):
    monkeypatch.setattr("spyt.submit.pyspark_version", "3.5.0")
    monkeypatch.setattr("spyt.submit.time.sleep", lambda s: None)


def test_endpoints_discover():
    with _patch_discovery({"master_spark": "h:7077", "master_rest": "h:6066",
                           "spark_cluster_version": "2.10.0"}):
        eps = RestClusterEndpoints.discover("//disc", MagicMock())
    assert (eps.master_host_port, eps.rest_host_port, eps.version) == ("h:7077", "h:6066", "2.10.0")
    assert eps.rest_base_url == "http://h:6066"


@pytest.mark.parametrize("missing,msg", [
    ("master_spark", "Spark master address not found"),
    ("master_rest", "Spark REST address not found"),
    ("spark_cluster_version", "Cluster version not found"),
])
def test_endpoints_discover_missing(missing, msg):
    values = {"master_spark": "h:1", "master_rest": "h:2", "spark_cluster_version": "v"}
    values[missing] = None
    with _patch_discovery(values), pytest.raises(RuntimeError, match=msg):
        RestClusterEndpoints.discover("//disc", MagicMock())


_BASE = "http://m:6066/v1/submissions"


@pytest.mark.parametrize("method,verb,path,body,arg", [
    ("status", "GET", "status/s1", {"success": True, "driverState": "RUNNING"}, "s1"),
    ("kill", "POST", "kill/s1", {"success": True}, "s1"),
    ("app_id", "GET", "getAppId/s1", {"success": True, "appId": "a"}, "s1"),
    ("app_status", "GET", "getAppStatus/a",
        {"success": True, "appState": "FINISHED"}, "a"),
    ("all_drivers", "GET", "status",
        {"statuses": [{"driverId": "d", "status": "RUNNING"}]}, None),
    ("submit", "POST", "submit", {"success": True, "submissionId": "d1"}, {"action": "X"}),
])
def test_rest_client_endpoints(method, verb, path, body, arg):
    client, session = _rest()
    session.request.return_value = _Resp(body)
    getattr(client, method)(arg) if arg is not None else getattr(client, method)()
    args, _ = session.request.call_args
    assert (args[0], args[1]) == (verb, f"{_BASE}/{path}")


def test_client_requires_proxy_and_discovery_path():
    with pytest.raises(TypeError, match="proxy and discovery_path are required"):
        SparkSubmissionClient(gateway=None, user="u", token="t")


@pytest.mark.parametrize("response,expected", [
    ({"success": True, "driverState": "RUNNING"}, "RUNNING"),
    ({"success": True, "driverState": "FINISHED"}, "FINISHED"),
    ({"success": False}, "UNKNOWN"),
])
def test_get_status_branches(response, expected):
    rest = MagicMock()
    rest.status.return_value = response
    client, _ = _client(rest)
    assert client.get_status("s1") is SubmissionStatus(expected)


def test_get_status_returns_undefined_on_network_error():
    import requests
    rest = MagicMock()
    rest.status.side_effect = requests.exceptions.ConnectionError("net")
    client, _ = _client(rest)
    with patch.object(client, "_force_cluster_update") as forced:
        assert client.get_status("s1") is SubmissionStatus.UNDEFINED
        forced.assert_called_once()


def test_get_app_status_chain_and_unknown():
    rest = MagicMock()
    rest.app_id.return_value = {"success": True, "appId": "a99"}
    rest.app_status.return_value = {"success": True, "appState": "RUNNING"}
    client, _ = _client(rest)
    assert client.get_app_status("s1") is ApplicationStatus.RUNNING
    rest.app_id.assert_called_once_with("s1")
    rest.app_status.assert_called_once_with("a99")
    rest.app_id.return_value = {"success": False}
    rest.app_status.reset_mock()
    assert client.get_app_status("s2") is ApplicationStatus.UNKNOWN
    rest.app_status.assert_not_called()


def test_kill_and_drivers_filter():
    rest = MagicMock()
    rest.kill.return_value = {"success": True}
    rest.all_drivers.return_value = [
        {"driverId": "d-1", "status": "RUNNING"},
        {"driverId": "d-2", "status": "FINISHED"},
    ]
    client, _ = _client(rest)
    assert client.kill("s1") is True
    assert (client.get_active_drivers(), client.get_completed_drivers()) == (["d-1"], ["d-2"])
    assert sorted(client.get_all_drivers()) == ["d-1", "d-2"]


def test_submit_python_app(monkeypatch):
    rest = MagicMock()
    rest.submit.return_value = {"success": True, "submissionId": "sub-1"}
    _stub_submit_env(monkeypatch)
    client, _ = _client(rest)
    launcher = (client.new_launcher()
                .set_app_resource("yt:///j/main.py")
                .add_app_args("--in", "x")
                .set_conf("spark.executor.instances", "5")
                .set_conf("spark.hadoop.yt.token", "USER_TRIED"))
    assert client.submit(launcher) == "sub-1"
    body = rest.submit.call_args[0][0]
    assert body["action"] == "SpytSubmitRequest"
    assert body["appResource"] == "yt:///j/main.py"
    assert body["mainClass"] is None
    assert body["appArgs"] == ["--in", "x"]
    sp = body["sparkProperties"]
    assert sp["spark.executor.instances"] == "5"
    assert sp["spark.app.name"] == "main.py"
    assert sp["spark.hadoop.yt.proxy"] == "test-proxy"
    assert sp["spark.hadoop.yt.user"] == "alice"
    assert sp["spark.hadoop.yt.token"] == "t0k"


def test_submit_jar(monkeypatch):
    rest = MagicMock()
    rest.submit.return_value = {"success": True, "submissionId": "sub-2"}
    _stub_submit_env(monkeypatch)
    client, _ = _client(rest)
    launcher = (client.new_launcher().set_app_resource("yt:///j/my.jar")
                .set_main_class("com.X").add_app_args("a", "b"))
    assert client.submit(launcher) == "sub-2"
    body = rest.submit.call_args[0][0]
    assert body["action"] == "SpytSubmitRequest"
    assert body["mainClass"] == "com.X"
    assert body["appArgs"] == ["a", "b"]


def test_wait_final_bounded_on_persistent_undefined(monkeypatch):
    rest = MagicMock()
    rest.status.side_effect = __import__("requests").exceptions.ConnectionError("down")
    client, _ = _client(rest)
    monkeypatch.setattr("spyt.submit.time.sleep", lambda s: None)
    with patch.object(client, "_force_cluster_update"):
        with pytest.raises(RuntimeError, match="consecutive polls"):
            client.wait_final("s1", ping_period=0, max_undefined_in_a_row=3)


@pytest.mark.parametrize("enable_retry,attempts,limit,match", [
    (True, 2, 5, None),
    (False, 1, 5, "retry is disabled"),
    (True, 3, 2, "retry limit 2 exceeded"),
])
def test_submit_retry_behavior(monkeypatch, enable_retry, attempts, limit, match):
    rest = MagicMock()
    rest.submit.side_effect = (
        [RuntimeError("temporary network error"), {"success": True, "submissionId": "ok"}]
        if match is None else RuntimeError("persistent server error"))
    _stub_submit_env(monkeypatch)
    client, _ = _client(rest)
    monkeypatch.setattr(client, "_force_cluster_update", lambda: None)
    launcher = client.new_launcher().set_app_resource("yt:///j.py")
    cfg = RetryConfig(enable_retry=enable_retry, retry_limit=limit,
                     retry_interval=timedelta(seconds=0))
    if match is None:
        assert client.submit(launcher, cfg) == "ok"
    else:
        with pytest.raises(RuntimeError, match=match):
            client.submit(launcher, cfg)
    assert rest.submit.call_count == attempts


def _http_error(status, text="err"):
    import requests
    return requests.exceptions.HTTPError(response=SimpleNamespace(status_code=status, text=text))


@pytest.mark.parametrize("side_effect,return_value,raises_match,returns,expected_calls", [
    pytest.param(_http_error(400, "missing field"), None,
                 r"rejected by master \(status 400\)", None, 1, id="4xx-rejected"),
    pytest.param([_http_error(503, "down"), {"success": True, "submissionId": "ok"}], None,
                 None, "ok", 2, id="5xx-retried"),
    pytest.param(None, {"success": False, "message": "duplicate submissionId"},
                 "Submission failed", None, 1, id="success-false-rejected"),
])
def test_submit_master_response_handling(monkeypatch, side_effect, return_value,
                                          raises_match, returns, expected_calls):
    rest = MagicMock()
    if side_effect is not None:
        rest.submit.side_effect = side_effect
    else:
        rest.submit.return_value = return_value
    _stub_submit_env(monkeypatch)
    client, _ = _client(rest)
    monkeypatch.setattr(client, "_force_cluster_update", lambda: None)
    launcher = client.new_launcher().set_app_resource("yt:///j.py")
    cfg = RetryConfig(enable_retry=True, retry_limit=5,
                     retry_interval=timedelta(seconds=0))
    if raises_match is not None:
        with pytest.raises(RuntimeError, match=raises_match):
            client.submit(launcher, cfg)
    else:
        assert client.submit(launcher, cfg) == returns
    assert rest.submit.call_count == expected_calls


@pytest.mark.parametrize("failure", [
    {"success": False, "message": "token=test-secret"},
    HTTPError("token=test-secret", response=SimpleNamespace(status_code=400, text="token=test-secret")),
    RuntimeError("token=test-secret"),
], ids=["rejected-response", "http-error", "retry-exhausted"])
def test_submit_redacts_secrets_in_logs_and_traceback(caplog, monkeypatch, failure):
    monkeypatch.setattr(logging.getLogger("spyt"), "propagate", True)
    client, rest = _client()
    rest.submit.side_effect = [RuntimeError("token=test-secret"), failure]
    launcher = client.new_launcher().set_app_resource("yt:///app.py")
    with pytest.raises(RuntimeError) as error:
        client.submit(launcher, RetryConfig(retry_limit=1, retry_interval=timedelta(0)))

    traceback = "".join(format_exception(type(error.value), error.value, error.value.__traceback__))
    assert "test-secret" not in caplog.text + traceback
    assert "token=***" in caplog.text
    assert "token=***" in str(error.value)


def test_task_proxy_rest_discovery_and_authentication():
    from spyt.task_proxy import TaskProxyInfo
    from spyt.utils import SparkDiscovery

    discovery = SparkDiscovery("//disc")
    enabled_path = discovery.conf().join("spark_conf").join("spark.ytsaurus.taskProxy.enabled")
    yt_client = MagicMock()
    yt_client.exists.return_value = True
    yt_client.get.side_effect = {
        str(enabled_path): "true",
        TaskProxyInfo.CONFIG: {"base_domain": "proxy.example.test"},
    }.__getitem__
    endpoints = RestClusterEndpoints("internal:7077", "internal:6066", "2.13.0")
    expected_url = "https://proxy.example.test/tasks/id/op-1/master/rest/v1/submissions/status/d1"
    with patch.object(RestClusterEndpoints, "discover", return_value=endpoints), \
         patch("spyt.utils.yt_list", return_value=["op-1"]) as list_node, \
         patch("spyt.submit.requests.Session") as session:
        response = session.return_value.request.return_value
        response.status_code = 200
        response.json.return_value = {"success": True, "driverState": "FINISHED"}
        client = SparkSubmissionClient(proxy="test-proxy", discovery_path="//disc", token="test-token",
                                       yt_client=yt_client)

        assert client.get_status("d1") is SubmissionStatus.FINISHED

        session.return_value.request.assert_called_once_with(
            "GET", expected_url, json=None, headers={"Authorization": "OAuth test-token"},
            timeout=30.0, allow_redirects=False,
        )
    list_node.assert_called_once_with(discovery.operation(), client=yt_client)
    yt_client.read_table.assert_not_called()


@pytest.mark.parametrize("configured", [None, "false"])
def test_task_proxy_disabled_uses_direct_rest(configured):
    yt_client = MagicMock()
    yt_client.exists.return_value = configured is not None
    yt_client.get.return_value = configured
    endpoints = RestClusterEndpoints("internal:7077", "internal:6066", "2.13.0")
    with patch.object(RestClusterEndpoints, "discover", return_value=endpoints), \
         patch("spyt.submit.requests.Session") as session:
        session.return_value.request.return_value = _Resp({"success": True, "driverState": "RUNNING"})
        client = SparkSubmissionClient(proxy="test-proxy", discovery_path="//disc", token="test-token",
                                       yt_client=yt_client)

        assert client.get_status("d1") is SubmissionStatus.RUNNING

        session.return_value.request.assert_called_once_with(
            "GET", "http://internal:6066/v1/submissions/status/d1", json=None, headers={},
            timeout=30.0, allow_redirects=True,
        )


def test_task_proxy_rest_rejects_redirects():
    rest_url = "https://proxy.example.test/tasks/id/op-1/master/rest"
    session = MagicMock()
    response = session.request.return_value
    response.status_code = 302
    client = SparkRestClient(RestClusterEndpoints("m:7077", "m:6066", "2.13.0", task_proxy_url=rest_url),
                             session=session)

    with pytest.raises(HTTPError, match="Unexpected redirect from task proxy: HTTP 302"):
        client.status("d1")

    assert session.request.call_args.kwargs["allow_redirects"] is False
    response.json.assert_not_called()


@pytest.mark.parametrize("rest_url", [None, "https://proxy.example.test/tasks/id/op-1/master/rest"])
@pytest.mark.parametrize("state,exit_code", [("FINISHED", 0), ("FAILED", 1)])
def test_raw_submit_uses_python_rest_client(tmp_path, monkeypatch, rest_url, state, exit_code):
    from spyt.standalone import raw_submit
    from spyt.task_proxy import TaskProxyInfo

    monkeypatch.chdir(tmp_path)
    (tmp_path / "app.py").write_text("print('hello')\n", encoding="utf-8")
    (tmp_path / "lib.zip").touch()
    submission_id_file = tmp_path / "submission-id"
    yt_client = MagicMock()
    endpoints = RestClusterEndpoints("internal:7077", "internal:6066", "2.13.0")
    with patch.object(TaskProxyInfo, "master_rest_url", return_value=rest_url), \
         patch.object(RestClusterEndpoints, "discover", return_value=endpoints), \
         patch("spyt.standalone.check_permission", return_value={"action": "allow"}), \
         patch("spyt.utils.get_spyt_conf_dir", return_value=str(tmp_path)), \
         patch("spyt.utils.upload_file_to_cache", side_effect=["//tmp/app", "//tmp/lib"]) as upload, \
         patch("spyt.utils.cypress_copy") as copy, \
         patch("spyt.standalone.subprocess.call") as spark_submit, \
         patch("spyt.submit.call_get_proxy_address_url", return_value="test-proxy"), \
         patch("spyt.submit.get_user_name", return_value="alice"), \
         patch("spyt.submit.get_token", return_value="test-token"), \
         patch("spyt.submit.requests.Session") as session:
        response = session.return_value.request.return_value
        response.status_code = 200
        response.json.side_effect = [
            {"success": True, "submissionId": "d1"},
            {"success": True, "driverState": state},
        ]

        assert raw_submit("//disc", str(tmp_path / "no-spark"), [
            "--deploy-mode=cluster", "--conf", "spark.app.name=proxy-smoke",
            "--conf", "spark.executor.memory=1g",
            "--conf", f"spark.rest.client.submissionIdFile={submission_id_file}",
            "--py-files", "local:/lib.zip", "local:/app.py", "--input", "sample",
        ], python_version="3.13", client=yt_client) == exit_code

    spark_submit.assert_not_called()
    assert [Path(upload_call.args[0]).resolve() for upload_call in upload.call_args_list] == [
        tmp_path / "app.py", tmp_path / "lib.zip",
    ]
    assert [upload_call.kwargs for upload_call in upload.call_args_list] == [{"client": yt_client}] * 2
    assert copy.call_args_list == [
        call("//tmp/app", "//tmp/app.py", ignore_existing=True, client=yt_client),
        call("//tmp/lib", "//tmp/lib.zip", ignore_existing=True, client=yt_client),
    ]
    assert submission_id_file.read_text() == "d1"
    submit, status = session.return_value.request.call_args_list
    base_url = rest_url or "http://internal:6066"
    assert submit.args == ("POST", f"{base_url}/v1/submissions/submit")
    assert status.args == ("GET", f"{base_url}/v1/submissions/status/d1")
    assert submit.kwargs["headers"].get("Authorization") == ("OAuth test-token" if rest_url else None)
    body = submit.kwargs["json"]
    assert body["action"] == "SpytSubmitRequest"
    assert body["appResource"] == "yt:///tmp/app.py"
    assert body["appArgs"] == ["--input", "sample"]
    assert body["sparkProperties"]["spark.app.name"] == "proxy-smoke"
    assert body["sparkProperties"]["spark.executor.memory"] == "1g"
    assert body["sparkProperties"]["spark.pyspark.python"] == "python3.13"
    assert body["sparkProperties"]["spark.submit.pyFiles"] == "yt:///tmp/lib.zip"


def test_rest_submit_options_and_properties(tmp_path):
    from spyt.submit import rest_submit

    properties = tmp_path / "spark.conf"
    properties.write_text("spark.driver.memory=1g\nspark.jars.packages=example:library:1.0\n", encoding="utf-8")
    submitter, rest = _client()
    rest.submit.return_value = {"success": True, "submissionId": "d1"}
    with patch("spyt.submit.SparkSubmissionClient", return_value=submitter), \
         patch("spyt.submit.call_get_proxy_address_url", return_value="test-proxy"), \
         patch("spyt.submit.get_user_name", return_value="alice"), \
         patch("spyt.submit.get_token", return_value="t0k"):
        assert rest_submit("//disc", [
            "--deploy-mode=cluster", "--properties-file", str(properties),
            "-c", "spark.driver.memory=2g",
            "-c", "spark.driver.extraJavaOptions=-Dexample.option=value",
            "-c", "spark.driver.supervise=true",
            "-c", "spark.archives=yt:///archive.zip#data",
            "-c", "spark.rest.client.awaitTermination.enabled=false",
            "yt:///app.py", "--input", "//tmp/input",
        ], None, False, MagicMock()) == 0

    body = rest.submit.call_args.args[0]
    conf = body["sparkProperties"]
    assert conf["spark.driver.memory"] == "2g"
    assert conf["spark.jars.packages"] == "example:library:1.0"
    assert conf["spark.driver.extraJavaOptions"] == "-Dexample.option=value"
    assert conf["spark.driver.supervise"] == "true"
    assert conf["spark.archives"] == "yt:///archive.zip#data"
    assert body["appArgs"] == ["--input", "//tmp/input"]


@pytest.mark.parametrize("spark_args,use_rest", [
    (["--driver-memory", "2g", "yt:///app.py"], False),
    (["--proxy-user", "alice", "yt:///app.py"], False),
    (["-c", "spark.driver.memory=2g", "yt:///app.py"], True),
    (["yt:///app.py", "--driver-memory", "2g"], True),
])
def test_rest_submit_routes_options(tmp_path, spark_args, use_rest):
    from spyt.submit import _parse_submit_args, _supports_rest_submit

    with patch("spyt.utils.get_spyt_conf_dir", return_value=str(tmp_path)), patch.dict("os.environ", {}, clear=True):
        parsed_args = _parse_submit_args(["--deploy-mode=cluster"] + spark_args)
    assert _supports_rest_submit(*parsed_args) is use_rest
