FROM ubuntu:24.04

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates openjdk-17-jre-headless python3-venv \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /tests
RUN python3 -m venv /opt/venv
ENV PATH="/opt/venv/bin:${PATH}"

COPY common/__init__.py common/cluster.py common/cluster_utils.py common/helpers.py common/table_access.py common/
COPY tests/jobs/spark_id.py tests/jobs/spark_job_with_dependencies.py tests/jobs/dependencies.py tests/jobs/
COPY compatibility/conftest.py compatibility/test_*.py compatibility/
COPY compatibility/jobs/shuffle_join.py compatibility/jobs/
COPY compatibility/entrypoint.sh /entrypoint.sh

ENTRYPOINT ["/bin/bash", "/entrypoint.sh"]
