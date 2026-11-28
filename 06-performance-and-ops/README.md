# 06 · Performance and operations

[All projects and topics](../README.md)

Observe a hot key, read client metrics and configured quotas, and inspect Kafka's on-disk segment files.

With the [local Kafka broker](../README.md) running, run from the repo root:

```sh
./mvnw -pl 06-performance-and-ops compile exec:java -Dexec.args=ops-segments
sh 06-performance-and-ops/inspect-segments.sh ops-segments
```

One partition should receive at least 100 of the 120 writes. Find the matching `.log`, `.index` and `.timeindex` in the Kafka container. The security sample is for a separate secured test cluster; the local broker does not enable TLS/SASL or ACL authorization.

For a secured environment, see [TLS/SASL/ACLs](docs/security.md). The grant example changes permissions; use it only on a disposable authorized cluster. The normal ops run only observes client quotas.

## Concept notes

- [Hot partitions and key skew](docs/hot-partitions.md)
- [Sequential I/O, page cache and zero-copy](docs/storage.md)
- [Metrics, quotas and broker health](docs/metrics-quotas.md)
- [TLS, SASL and ACLs](docs/security.md)
