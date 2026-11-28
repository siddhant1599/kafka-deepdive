#!/bin/sh
set -eu
export COMPOSE_IGNORE_ORPHANS=true
run="$(date +%s)-$$"
worker="kafka-deepdive-connect-$run"
topic="ecosystem-connect-$run"
trap 'docker rm -f "$worker" >/dev/null 2>&1 || true' EXIT
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 \
  --create --topic "$topic" --partitions 1 --replication-factor 1
docker compose run --no-deps --detach --name "$worker" \
  --volume "$PWD/07-ecosystem/connect:/lab:ro" --entrypoint sh kafka -c '
    printf "order-7 created\norder-7 paid\n" >/tmp/connect-orders.txt
    sed "s/ecosystem-connect-orders/$1/; s/name=orders-file-/name=$1-/" /lab/source.properties >/tmp/source.properties
    sed "s/ecosystem-connect-orders/$1/; s/name=orders-file-/name=$1-/" /lab/sink.properties >/tmp/sink.properties
    exec /opt/kafka/bin/connect-standalone.sh /lab/worker.properties /tmp/source.properties /tmp/sink.properties
  ' sh "$topic" >/dev/null
for i in $(seq 1 35); do
  if docker exec "$worker" grep -q "order-7 paid" /tmp/connect-orders-result.txt 2>/dev/null; then
    docker exec "$worker" cat /tmp/connect-orders-result.txt
    exit 0
  fi
  sleep 1
done
docker logs "$worker" >&2
exit 1
