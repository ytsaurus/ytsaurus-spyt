#!/bin/bash
set -e

: "${SPYT_VERSION:?Set SPYT_VERSION to the ytsaurus-spyt package version to test}"

packages=(pytest "ytsaurus-spyt[all]==${SPYT_VERSION}")
if [[ -n "${SPARK_VERSION:-}" ]]; then
    packages+=("pyspark==${SPARK_VERSION}")
fi

python -m pip install --no-cache-dir "${packages[@]}"
exec python -m pytest -ra -v compatibility "$@"
