# Kafka Deep Dive

Eight standalone Java 17 labs for Kafka interview prep. Each concept note has a diagram, explanation, code excerpt and a GitHub link to the exact source lines. Everything is Markdown: read it in a local editor or on GitHub without exporting a PDF. The core labs use the Kafka Java client; the ecosystem lab also uses Kafka Streams and Spring Boot with JDBC.

## Run a lab

Install a JDK 17 or later and Docker with Compose v2. The included Maven Wrapper downloads Maven on the first run; Maven also downloads the Java dependencies. Python 3.10+ is needed for the documentation tools and optional Schema Registry demo. Run these commands from the extracted repository root:

```sh
docker compose up -d --wait
./mvnw -pl 01-core-log compile exec:java
docker compose down -v
```

On Windows, run the POSIX shell examples in WSL with Docker integration or use `.\mvnw.cmd` in PowerShell for Maven commands. If an extractor didn't preserve Linux executable permissions, use `sh ./mvnw` or run `chmod +x mvnw`. All demo endpoints are loopback-only; do not expose the PLAINTEXT containers externally. `docker compose down -v` removes the lab data.

Projects can run individually with `./mvnw -pl <project> compile exec:java`, or with `./mvnw -f <project>/pom.xml compile exec:java`. The replication project has [its own three-node cluster](05-replication/README.md). Connect and the Schema Registry each have [additional ecosystem commands](07-ecosystem/README.md). To build all projects without Kafka, run `./mvnw verify`. To run all Java demos in disposable clusters, stop any running lab clusters first (ports are fixed) and run `sh scripts/smoke.sh`.

## Study map

Start with the [log](01-core-log/README.md), [producers](02-producers/README.md), [consumers](03-consumers/README.md) and [delivery semantics](04-delivery-semantics/README.md). Then practice tracing failures, sizing a system and choosing a broker in the [order-events design drill](08-system-design/docs/pipeline.md). Tags describe suggested prep depth, not an interview rubric.

| Concept | Level | Project |
| --- | --- | --- |
| [Durable append-only log and broker flow](01-core-log/docs/append-log.md) | SDE1 + SDE2 | [Core log](01-core-log/README.md) |
| [Partitions and parallelism](01-core-log/docs/partitions.md) | SDE1 + SDE2 | [Core log](01-core-log/README.md) |
| [Per-partition ordering and keys](01-core-log/docs/ordering.md) | SDE1 + SDE2 | [Core log](01-core-log/README.md) |
| [Time/size retention and replay](01-core-log/docs/retention.md) | SDE1 + SDE2 | [Core log](01-core-log/README.md) |
| [Log compaction and tombstones](01-core-log/docs/compaction.md) | SDE2 | [Core log](01-core-log/README.md) |
| [Record keys and partitioner behavior](02-producers/docs/partitioner.md) | SDE1 + SDE2 | [Producers](02-producers/README.md) |
| [Producer acknowledgments](02-producers/docs/acks.md) | SDE1 + SDE2 | [Producers](02-producers/README.md) |
| [Retries, ambiguous timeouts and idempotent writes](02-producers/docs/retries.md) | SDE2 | [Producers](02-producers/README.md) |
| [Batching, compression and trade-offs](02-producers/docs/batching.md) | SDE2 | [Producers](02-producers/README.md) |
| [Consumer groups and fan-out](03-consumers/docs/consumer-groups.md) | SDE1 + SDE2 | [Consumers](03-consumers/README.md) |
| [Offsets, commits and restart position](03-consumers/docs/offsets.md) | SDE1 + SDE2 | [Consumers](03-consumers/README.md) |
| [Rebalancing and the scaling ceiling](03-consumers/docs/rebalancing.md) | SDE1 + SDE2 | [Consumers](03-consumers/README.md) |
| [Poll loop, heartbeats and timeouts](03-consumers/docs/poll-heartbeat.md) | SDE2 | [Consumers](03-consumers/README.md) |
| [Consumer lag and backlog diagnosis](03-consumers/docs/lag.md) | SDE2 | [Consumers](03-consumers/README.md) |
| [At-most-once and at-least-once delivery](04-delivery-semantics/docs/commit-order.md) | SDE1 + SDE2 | [Delivery semantics](04-delivery-semantics/README.md) |
| [Kafka transactions and exactly-once boundaries](04-delivery-semantics/docs/exactly-once.md) | SDE2 | [Delivery semantics](04-delivery-semantics/README.md) |
| [Idempotent consumption and duplicate side effects](04-delivery-semantics/docs/idempotency.md) | SDE2 | [Delivery semantics](04-delivery-semantics/README.md) |
| [Poison messages, retry topics and dead-letter queues](04-delivery-semantics/docs/retries-dlq.md) | SDE2 | [Delivery semantics](04-delivery-semantics/README.md) |
| [Replication factor and leader failover](05-replication/docs/replication.md) | SDE1 + SDE2 | [Replication](05-replication/README.md) |
| [ISR, minimum ISR and write rejection](05-replication/docs/in-sync-replicas.md) | SDE2 | [Replication](05-replication/README.md) |
| [KRaft controller quorum vs. ZooKeeper](05-replication/docs/kraft.md) | SDE2 | [Replication](05-replication/README.md) |
| [Hot partitions and key skew](06-performance-and-ops/docs/hot-partitions.md) | SDE2 | [Performance and operations](06-performance-and-ops/README.md) |
| [Sequential I/O, page cache and zero-copy](06-performance-and-ops/docs/storage.md) | SDE2 | [Performance and operations](06-performance-and-ops/README.md) |
| [Metrics, quotas and broker health](06-performance-and-ops/docs/metrics-quotas.md) | SDE2 | [Performance and operations](06-performance-and-ops/README.md) |
| [TLS, SASL and ACLs](06-performance-and-ops/docs/security.md) | SDE2 | [Performance and operations](06-performance-and-ops/README.md) |
| [Kafka Connect sources, sinks, workers and tasks](07-ecosystem/docs/connect.md) | SDE2 | [Ecosystem](07-ecosystem/README.md) |
| [Kafka Streams transforms, joins, state and windows](07-ecosystem/docs/streams.md) | SDE2 | [Ecosystem](07-ecosystem/README.md) |
| [Schema Registry and compatibility](07-ecosystem/docs/schema-registry.md) | SDE2 | [Ecosystem](07-ecosystem/README.md) |
| [CDC, Debezium and the transactional outbox](07-ecosystem/docs/cdc-outbox.md) | SDE2 | [Ecosystem](07-ecosystem/README.md) |
| [Asynchronous pipelines, fan-out and real-time analytics](08-system-design/docs/pipeline.md) | SDE1 + SDE2 | [System design](08-system-design/README.md) |
| [Kafka vs. RabbitMQ](08-system-design/docs/rabbitmq.md) | SDE1 + SDE2 | [System design](08-system-design/README.md) |
| [Kafka vs. Amazon SQS](08-system-design/docs/sqs.md) | SDE2 | [System design](08-system-design/README.md) |
| [Kafka/MSK vs. Kinesis Data Streams](08-system-design/docs/kinesis.md) | SDE2 | [System design](08-system-design/README.md) |

## Maintain docs and exact-line links

1. Wrap teaching code in a named region, for example `// region manual-commit` and `// endregion` in Java.
2. Under the explanation, reference the repo-relative file and region using the `snippet` comment pattern in an existing [concept note](03-consumers/docs/offsets.md). No line numbers or commit hashes are maintained by hand.
3. Run `python3 scripts/snippets.py` and commit source and regenerated Markdown together. Locally, `python3 scripts/snippets.py --check` verifies the same relative links and snippet contents as the [GitHub push and PR workflow](.github/workflows/check.yml).

These relative links follow the branch or commit you're reading on GitHub. The `#L…` fragment highlights the lines in GitHub's file viewer; a local Markdown viewer may only open the file, but the snippet is visible in the note either way. The delivered ZIP includes `.git`: from the extracted root, run `git log --oneline` to see the commit history before adding your own remote.
