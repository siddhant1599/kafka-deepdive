#!/bin/sh
set -eu

topic=${1:-ops-segments}
case "$topic" in
  *[!a-zA-Z0-9._-]*|"") echo "Pass a Kafka topic name" >&2; exit 2 ;;
esac

# region inspect-segments
docker compose exec -T kafka sh -eu -c '
  dir=$(sed -n "s/^log.dirs=//p" /opt/kafka/config/server.properties)
  dir=${dir:-/tmp/kafka-logs}
  files=$(find "$dir" -maxdepth 2 -path "*/$1-*/*" -type f | sort)
  if [ -z "$files" ]; then
    printf "No segment files found for %s under %s\n" "$1" "$dir" >&2
    exit 1
  fi
  printf "log.dirs=%s\n%s\n" "$dir" "$files"
' sh "$topic"
# endregion
