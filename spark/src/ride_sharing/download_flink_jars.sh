#!/usr/bin/env bash
# Downloads the Flink JDBC connector (core + PostgreSQL dialect) and the
# PostgreSQL JDBC driver into ./jars. The Kafka connector is already in
# /opt/flink/lib in the course image (infra/flink/base/Dockerfile).
#
# Run once, inside the flink-jobmanager container:
#   cd /opt/flink/work-dir/src/ride_sharing && bash download_flink_jars.sh
set -euo pipefail
cd "$(dirname "$0")"
mkdir -p jars
M=https://repo1.maven.org/maven2
for url in \
  "$M/org/apache/flink/flink-connector-jdbc-core/4.0.0-2.0/flink-connector-jdbc-core-4.0.0-2.0.jar" \
  "$M/org/apache/flink/flink-connector-jdbc-postgres/4.0.0-2.0/flink-connector-jdbc-postgres-4.0.0-2.0.jar" \
  "$M/org/postgresql/postgresql/42.7.13/postgresql-42.7.13.jar"; do
  echo "Downloading $(basename "$url")"
  curl -fsSL -o "jars/$(basename "$url")" "$url"
done
ls -la jars
