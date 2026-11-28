#!/bin/sh
set -eu
cd "$(dirname "$0")/.."

export COMPOSE_PROJECT_NAME="deepdive-smoke-$$"
replication_project="deepdive-replication-$$"
replication() {
  docker compose -f 05-replication/compose.yaml -p "$replication_project" "$@"
}
cleanup() {
  replication down -v >/dev/null 2>&1 || true
  docker compose down -v >/dev/null 2>&1 || true
}
trap cleanup EXIT

mvnw=${MVN:-./mvnw}
unset KAFKA_BOOTSTRAP
docker compose up -d --wait
for project in 01-core-log 02-producers 03-consumers 04-delivery-semantics \
    06-performance-and-ops 07-ecosystem 08-system-design; do
  "$mvnw" -B -ntp -pl "$project" compile exec:java
done
replication up -d --wait
KAFKA_BOOTSTRAP=localhost:29092,localhost:29093,localhost:29094 \
  "$mvnw" -B -ntp -pl 05-replication compile exec:java
