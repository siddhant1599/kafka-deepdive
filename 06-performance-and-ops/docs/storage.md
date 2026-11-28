# Sequential I/O, page cache and zero-copy

**Level:** SDE2 · [Project lab](../README.md)

```text
append batch → active segment → OS page cache
fetch segment → plaintext transfer path → socket
```

The broker appends batches using mostly sequential I/O per active segment; the OS page cache can serve recent reads without physical disk I/O. Kafka can use a file-to-socket zero-copy path for eligible plaintext fetches, reducing user-space copying; TLS generally changes that path and cold reads or many active partitions can still be disk-bound. The shell demo locates log and index segments; it does not measure syscalls, physical disk I/O or page-cache hit rate.

<!-- snippet: 06-performance-and-ops/inspect-segments.sh#inspect-segments -->

[Open inspect-segments.sh on GitHub (lines 10–19)](../inspect-segments.sh#L10-L19)

```bash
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
```

<!-- /snippet -->

**Try it:** Inspect a lab topic's files, then explain why a cached benchmark does not size cold replay capacity.
