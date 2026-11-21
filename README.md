# Nexa

Nexa processes Ratchet reservation events locally into traceable Delta tables,
resource-level metrics, and an auditable availability-pressure report.

```text
Ratchet → Redpanda/Kafka → Spark → Bronze → event Silver → window metrics → SQL report
                                  raw      validated      five-minute
                                  records  unique events  resource windows
                                               └→ quarantine
```

The completed local v1 covers ingestion, validation, durable event deduplication,
quarantine, event-time aggregation, checkpoint recovery, SQL reporting, and one
fixed deterministic rule. Python/PySpark runs in Docker Compose using local
storage and no paid service. Gold uses the existing Spark SQL engine.

## Requirements

- Docker and Docker Compose.
- Redpanda reachable as `redpanda:29092` on `ecosistema-network`.
- Ratchet publishes to `reservation.events.v1`, with `resourceId` as the key.

The pinned stack is Spark 3.5.8, Scala 2.12, Java 17, Python 3.10, Delta Lake
3.3.0, and the Spark Kafka connector 3.5.8, using `local[2]`. Maven dependencies
are resolved at startup and cached inside each container under `/tmp/.ivy2`.

Nexa consumes Ratchet's topic independently. The internal pipeline reads Kafka
and Delta. The optional HTTP integration check uses Ratchet's isolated demo.

## Start the pipeline

Prepare the shared network:

```bash
docker network inspect ecosistema-network >/dev/null 2>&1 || docker network create ecosistema-network
```

For the sibling Ratchet repository, first configure its required database
secrets as documented by Ratchet. Compose validates those variables even when
starting only Redpanda. From that configured environment:

```bash
docker compose -f ../Ratchet-Payments-Engine/infra/docker-compose.yml up -d redpanda
nexa_broker_id="$(docker compose -f ../Ratchet-Payments-Engine/infra/docker-compose.yml ps -q redpanda)"
docker network connect --alias redpanda ecosistema-network "$nexa_broker_id"
docker compose -f ../Ratchet-Payments-Engine/infra/docker-compose.yml exec redpanda rpk cluster info
```

Run the network connection once, and repeat it if Ratchet's broker container is
recreated. Create the topic if it does not exist:

```bash
docker compose -f ../Ratchet-Payments-Engine/infra/docker-compose.yml exec redpanda \
  rpk topic create reservation.events.v1 --partitions 1 --replicas 1
```

Validate the setup and start Nexa:

```bash
docker compose config --quiet
docker compose run --rm --no-deps spark-smoke-test
docker compose up -d spark-bronze spark-silver-events spark-window-metrics
docker compose logs -f spark-bronze spark-silver-events spark-window-metrics
```

The smoke check prints `NEXA_SMOKE_TEST_OK`. Start the pipeline before generating
controlled Ratchet traffic. On a new checkpoint, Bronze starts at Kafka's latest
offsets. Existing checkpoints restore their saved progress.

The one-shot initializer prepares local storage for UID/GID `185`. The Spark
services run as the image's non-root user. Existing tables and checkpoints are
preserved. Silver waits for committed Bronze, and metrics wait for event Silver
and their saved live-only starting version.

## Read the report

After the window-metrics service has committed finalized metrics:

```bash
docker compose run --rm -T --no-deps spark-gold-report
```

The finite command prints one JSON object per resource/window after Spark startup
messages, ordered by window start and resource. Each invocation reads the current
committed Delta snapshot. It includes all window metrics plus:

| Field | Meaning |
|---|---|
| `rule_id` | `availability_pressure_v1` |
| `min_attempts` | 20 |
| `min_rejection_rate` | 0.5 |
| `rejection_rate` | Rejected events divided by attempts, null with zero attempts |
| `availability_pressure` | True with at least 20 attempts and at least 50% rejected |

Attempts are created holds plus insufficient-availability rejections. The flag
compares decimal integer counts exactly, including signed-long boundary values.
The displayed rate uses a double. The fixed thresholds are demo values without
production calibration or a claim of fraud or causality.

The report mounts only the metrics table, read-only, runs as `spark`, disables
Spark UI, and publishes no ports. The `report` profile keeps the finite command
out of normal Compose startup. It uses the default bridge to download pinned
Maven dependencies. A missing source table fails clearly. An empty committed
table produces zero rows.

## Stored data and guarantees

```text
data/
├── bronze/
├── silver_events/
├── quarantine_events/
├── gold/windows/
└── checkpoint/
    ├── bronze/
    ├── silver_events/
    ├── window_metrics/
    └── window_metrics.starting_version.json
```

All generated data is ignored by Git. Keep each output with its checkpoint,
and keep H5's sidecar with its checkpoint. Use one writer per table/checkpoint.
Restart without deleting state:

```bash
docker compose stop spark-bronze spark-silver-events spark-window-metrics
docker compose up -d spark-bronze spark-silver-events spark-window-metrics
```

**Bronze** preserves one raw row per Kafka publication, including `key`, `value`,
`topic`, `partition`, `offset`, and Kafka `timestamp`. Producer duplicates remain
as separate evidence. Native Delta streaming commit semantics cover replay with
the same query/checkpoint. This does not establish global exactly-once delivery.

**Event Silver** validates the five Ratchet event types, version, JSON scalar
shape, UUIDs, Kafka key/resource consistency, explicit UTC timestamps, holder
reference, and type-specific payloads. REJECTED is valid without `holdId`, requires
`requestedUnits = 1`, and requires signed-Java-int `availableUnits <= 0`.
Compatible additional JSON fields remain available in Bronze.

Java Instant precision through nanoseconds is accepted. Spark stores typed
columns at microsecond precision, while canonical content retains differences
below that precision. Existing microsecond canonical values retain their legacy
form. Events over five minutes ahead of their persisted Kafka timestamp are
quarantined. Processing wall-clock time is not the validation reference.

Silver retains one accepted event per `eventId` across all retained Silver data.
Existing accepted content wins. New candidates use Kafka timestamp, topic,
partition, and offset as deterministic ordering. Equivalent JSON is one event;
conflicting content is quarantined. Different events sharing a `holdId` remain
separate. There is no Silver watermark, so valid old events remain eligible.

Silver and quarantine use insert-only merges. Their writes are separate Delta
transactions, and a retried batch converges after a partial write. Quarantine is
idempotent by topic/partition/offset within one topic lifetime. A recreated topic
requires separate quarantine data so reused offsets cannot collide.

**Window metrics** read only event Silver. First startup saves the version after
the current committed Silver snapshot, then waits for that exact version. The
saved boundary survives startup failures and restarts. Missing sidecar state
with an existing checkpoint fails. Window metrics deliberately begin with new commits.

Events group by resource into UTC five-minute `[start, end)` windows using
`occurredAt`, with a five-minute watermark. Finalized windows are appended.
Event-time progress from any resource can finalize windows for other resources.
A quiet stream may leave its last windows open indefinitely. A valid event too
late for window metrics stays in Silver and cannot change a finalized window. Source updates
and deletes use Delta's default failure behavior.

Metrics include exact created, confirmed, released, expired, rejected, and
attempt counts. `approx_distinct_holders` estimates holders among created and
rejected events using `rsd = 0.05`. That parameter is not a per-result error
guarantee. Lifecycle-only windows have zero attempts and attempt holders.

The implementation follows the pinned
[Spark streaming guide](https://spark.apache.org/docs/3.5.8/structured-streaming-programming-guide.html)
and [Delta 3.3.0 documentation](https://github.com/delta-io/delta/tree/v3.3.0/docs/source).
Local execution evidence and documented engine properties have different scopes.

## Verification

Checks use disposable containers and temporary tables/checkpoints. The following
broker publishes no host ports. Create a fresh broker for a verification campaign:

```bash
docker network create nexa-verification
docker run -d --name nexa-verification-broker --network nexa-verification \
  --cpus 1 --memory 768m \
  docker.redpanda.com/redpandadata/redpanda:v24.2.7 \
  redpanda start --smp 1 --memory 512M --reserve-memory 0M --overprovisioned \
  --kafka-addr PLAINTEXT://0.0.0.0:9092 \
  --advertise-kafka-addr PLAINTEXT://nexa-verification-broker:9092
docker exec nexa-verification-broker rpk cluster info
docker exec nexa-verification-broker rpk topic create reservation.events.v1 \
  --partitions 3 --replicas 1
```

If the broker is still starting, repeat `rpk cluster info` before creating the
topic. Define this helper from the Nexa repository:

```bash
nexa_check() {
  docker run --rm --network nexa-verification --cpus 2 --memory 2g \
    -v "$PWD:/workspace:ro" \
    apache/spark:3.5.8-scala2.12-java17-python3-ubuntu \
    /opt/spark/bin/spark-submit --master 'local[2]' \
    --driver-java-options=-XX:ActiveProcessorCount=2 \
    --py-files /workspace/streaming/silver_ingest.py \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8,io.delta:delta-spark_2.12:3.3.0 \
    --conf spark.jars.ivy=/tmp/.ivy2 --conf spark.ui.enabled=false \
    --conf spark.databricks.delta.snapshotPartitions=2 \
    --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
    --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
    "$@"
}

nexa_check /workspace/streaming/test_pipeline_load.py nexa-verification-broker:9092
nexa_check /workspace/streaming/test_pipeline.py nexa-verification-broker:9092
nexa_check /workspace/streaming/test_gold_report.py
nexa_check /workspace/streaming/test_bronze_ingest.py
nexa_check /workspace/streaming/test_silver_ingest.py
nexa_check /workspace/streaming/test_silver_ingest_stream.py
nexa_check /workspace/streaming/test_window_metrics.py
nexa_check /workspace/streaming/test_window_metrics_stream.py
```

The snapshot partition setting only speeds up small verification tables. The
fixed-rate check shares one Spark session and container across its three queries
and producer. Operational Compose runs three separate Spark services. Resource
measurements below apply to the combined test process. The fixed-rate test runs
first against the fresh topic. It targets 1,200 publications at 10 per second
over two minutes, including duplicate and invalid publications,
with a three-minute drain budget. It compares final window counts and flags with
its generated input and reports the observed rate, drain time, sampled Bronze
lag, and container memory peak where cgroup v2 exposes it.

On November 20, 2026, the fixed-rate check passed with 1,200 publications in
120 seconds, 1,081 unique input events, 108 duplicate publications, and 11 invalid
publications. It drained in 23.8 seconds, observed a maximum sampled Bronze lag
of 110 records, and verified 20 finalized windows. The container memory peak
reached its 2 GiB cap, so this measurement establishes no memory headroom. The
broker used one CPU and a 768 MiB cap.

The other pipeline check verifies 514 publications across three partitions,
502 accepted events, two quarantine records, two finalized resource windows, and
same-checkpoint restart. The report check covers zero attempts, both thresholds,
signed-long limits, empty tables, later commits, source preservation, and JSON
output. Silver checks include precision, conflicts, retries between output
writes, replay, and recovery. Window-metrics checks include lateness, quiet windows, saved
startup boundaries, races, source mutations, and checkpoint restoration.

For HTTP-origin events, run Ratchet's existing isolated demo as documented in
its `load-tests/README.md`, with a local Cypher JAR and a new output directory.
After it exits, read `broker_volume` from its `report.json` and set
`NEXA_DEMO_BROKER_VOLUME` to that exact synthetic volume:

```bash
docker run -d --name nexa-ratchet-verification --network nexa-verification \
  --cpus 1 --memory 768m \
  -v "${NEXA_DEMO_BROKER_VOLUME:?Set the synthetic broker volume from report.json}:/var/lib/redpanda/data" \
  docker.redpanda.com/redpandadata/redpanda:v24.2.7 \
  redpanda start --smp 1 --memory 512M --reserve-memory 0M --overprovisioned \
  --kafka-addr PLAINTEXT://0.0.0.0:9092 \
  --advertise-kafka-addr PLAINTEXT://nexa-ratchet-verification:9092
docker exec nexa-ratchet-verification rpk cluster info
nexa_check /workspace/streaming/test_ratchet_pipeline.py nexa-ratchet-verification:9092
```

This check consumes the isolated demo's retained topic from earliest offsets,
preserving the original HTTP payloads and Kafka coordinates. A synthetic clock
record is inserted only into temporary Silver to close all HTTP windows. The
clock window stays open and is excluded from the batch-reference comparison.

On November 20, 2026, 30 HTTP-origin publications produced 30 accepted events and
four verified finalized windows. Observed types were CREATED, CONFIRMED, EXPIRED,
and REJECTED. Unit checks cover RELEASED separately. That campaign reused local
Ratchet/Cypher binaries and passed its ownership, tampered-token, internal-access,
Redis-down expiry, lost-response, database recovery, and broker/process restart
checks. Its 32 concurrent HTTP requests produced 8 admitted holds, 17 stock
rejections, and 7 contention-exhausted responses.

Remove the verification containers and network after the campaign:

```bash
docker rm -f nexa-verification-broker nexa-ratchet-verification
docker network rm nexa-verification
```

## Operating limits

Kafka access and the shared Docker network are a local trusted boundary. Keep
personal data and secrets out of Git and use synthetic identities for demos.
There is one host, local disk, and one writer per output/checkpoint.

Silver retains event IDs and scans retained data during deduplication. Delta
history and small files grow with input. The report scans and sorts the full
finalized metrics history. Capacity depends on retained volume and host resources.
The finite verification campaigns establish their measured scenarios. Maximum
throughput, long-running retention behavior, and physical disk-loss recovery
remain outside the verified guarantees. The pressure thresholds remain fixed
demo parameters.

The historical `spark-silver` aggregate service, `streaming/silver_aggregate.py`,
and their tests remain available for earlier datasets. Its checkpoint-scoped
ID state grows indefinitely, its validation is weaker, and its metrics are not
the source of the current report. Start it explicitly with
`docker compose up -d spark-silver` only when working with that historical path.
Its `data/silver` table and checkpoint must stay paired.
