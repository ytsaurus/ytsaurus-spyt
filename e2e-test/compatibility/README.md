# SPYT compatibility tests

The suite runs a table copy and a job with a Python dependency both through direct submission and on a temporary SPYT
inner cluster. It also covers row-level access using Spark in the test Pod, YTsaurus shuffle in pull and push modes,
and querying a YTsaurus table through Query Tracker's SPYT engine.

Set the required `SPYT_VERSION` environment variable to the version deployed on the target cluster. The container
installs `ytsaurus-spyt[all]` at that version and pytest at startup, so it needs access to a Python package index.
Set `SPARK_VERSION` to match the Spark distribution deployed on the target cluster. If omitted, pip resolves a
compatible PySpark version, and its matching Spark distribution must be available on the target cluster.

The YTsaurus exec nodes need Python 3.12 and Java 17. The shuffle tests require the YTsaurus shuffle service with
push-based shuffle support and access to the `intermediate` account.

The Query Tracker test requires an enabled SPYT engine configured with deployed SPYT and Spark artifacts. Set
`spyt_version` and `spark_version` under `//sys/query_tracker/config/query_tracker/spyt_engine`.
The test uses the target cluster's `//sys/@cluster_name` and `YT_PROXY` by default. Set `SPYT_QT_CLUSTER` if Query
Tracker uses a different name for that cluster, or `SPYT_QT_PROXY` if the Spark driver needs a different proxy address.
`YT_TOKEN` must also allow running queries and reading their results.

Build from the `spark-over-yt` directory:

```sh
docker build -f e2e-test/compatibility/Dockerfile -t spyt-compatibility e2e-test
```

## Run on Kubernetes

The test Pod can run in the YTsaurus namespace or in a separate namespace. In either case, `YT_PROXY` points to the
internal HTTP proxy Service in the **YTsaurus namespace**, and the `YT_TOKEN` Secret goes in the **test Pod's namespace**.
The Pod needs DNS and network access to the HTTP proxy Service and the internal RPC proxy endpoints that it advertises.
The inner-cluster tests also need access to the Spark master's REST endpoint advertised in YTsaurus discovery.
If you use NetworkPolicies, allow that traffic between the relevant namespaces.

Edit [pod.yaml](pod.yaml) to point to a registry image your cluster can pull and to the HTTP proxy Service's DNS name and
port. The example uses `http-proxies-lb.ytsaurus.svc.cluster.local:80`. With the operator's `useShortNames: true` and
default HTTP proxy role, the Service is `http-proxies-lb`. With long names it is `http-proxies-lb-<cluster-name>`.
Use `kubectl -n <yt-namespace> get svc` to confirm the Service name and its HTTP port.

Set `SPYT_DOCKER_IMAGE` to a job image such as `registry.example.com/spyt-job:1.0`. It applies to directly submitted
Spark drivers and executors, and to the temporary inner cluster's master and worker. YTsaurus exec nodes need a job
environment that supports Docker images and access to pull the image.
Include `python3.12` on `PATH`, Java 17 at `/opt/jdk17`, and `bash`, `tar`, and `unzip` for SPYT setup.
Leave the variable empty or unset to use the cluster's default job environment. The Pod's `containers[].image`
specifies the pytest runner, which also runs the local Spark access tests.

Set `SPYT_CLUSTER_JAVA_HOME` to the Java installation path inside the inner cluster's master and worker jobs.
The default is `/opt/jdk17`. For local Docker runs, pass the setting with `-e SPYT_CLUSTER_JAVA_HOME=/path/to/jdk`.

The token must be accepted by the HTTP and RPC proxies and allow submitting operations, setting ACLs on temporary
tables under `//tmp`, and managing temporary test users and their tokens.

From the `spark-over-yt` directory, set `TEST_NAMESPACE` to an existing namespace and use a file containing the token
with no trailing newline:

```sh
TEST_NAMESPACE=spyt-tests
kubectl -n "$TEST_NAMESPACE" create secret generic spyt-compatibility --from-file=yt-token=/path/to/yt-token
kubectl -n "$TEST_NAMESPACE" create -f e2e-test/compatibility/pod.yaml
kubectl -n "$TEST_NAMESPACE" logs -f pod/spyt-compatibility-tests
```

The container runs pytest once and prints the report to the Pod logs. The Pod reaches `Succeeded` if pytest exits
successfully and `Failed` otherwise.

## Run locally

For the local `locytup` Docker cluster on Linux, route the Spark master's advertised Docker hostname through its
published ports:

```sh
YT_BACKEND_HOST=$(docker inspect -f '{{.Config.Hostname}}' yt.backend)
docker run --rm --network=host --add-host "$YT_BACKEND_HOST:127.0.0.1" \
  -e SPYT_VERSION=2.12.0 -e SPARK_VERSION=4.2.1 \
  -e YT_PROXY=localhost:8000 -e YT_TOKEN spyt-compatibility
```

To select a job image on a cluster that supports it, export `SPYT_DOCKER_IMAGE` and add `-e SPYT_DOCKER_IMAGE`
to the `docker run` command.
