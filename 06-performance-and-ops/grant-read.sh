#!/bin/sh
set -eu
: "${KAFKA_BOOTSTRAP:?Set KAFKA_BOOTSTRAP to the secured cluster}"
: "${KAFKA_ADMIN_CONFIG:?Set KAFKA_ADMIN_CONFIG to an authorized admin client properties file}"
: "${KAFKA_ACLS:=kafka-acls.sh}"

# region consumer-acls
"$KAFKA_ACLS" --bootstrap-server "$KAFKA_BOOTSTRAP" --command-config "$KAFKA_ADMIN_CONFIG" \
  --add --allow-principal User:fulfillment --consumer --topic orders --group fulfillment
# endregion
