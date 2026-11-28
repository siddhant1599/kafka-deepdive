# 03 · Consumers

[All projects and topics](../README.md)

Read a topic from two independent groups, checkpoint work and measure the remaining lag, then start three members on two partitions.

With the [local Kafka broker](../README.md) running, run from the repo root:

```sh
./mvnw -pl 03-consumers compile exec:java
```

Both services should read all records. Expect one idle member across the competing group, and at least one partition with committed-offset lag. The classic group protocol is explicit; heartbeat configuration differs for the newer consumer group protocol.

## Concept notes

- [Consumer groups and fan-out](docs/consumer-groups.md)
- [Offsets, commits and restart position](docs/offsets.md)
- [Rebalancing and the scaling ceiling](docs/rebalancing.md)
- [Poll loop, heartbeats and timeouts](docs/poll-heartbeat.md)
- [Consumer lag and backlog diagnosis](docs/lag.md)
