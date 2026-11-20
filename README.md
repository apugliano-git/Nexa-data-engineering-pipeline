# Nexa — Local reservation analytics

## Current verified state

Milestones 1 and 2 are implemented. The historical Milestone 3 aggregate job
is preserved. Milestone 4 adds durable event-level Silver and quarantine;
Milestone 5 adds a separate resource-level window-metrics table sourced from
H4. Existing aggregate tables and checkpoints are not migrated or replaced.
Milestones 6 and 7 add a read-only Spark SQL report and the deterministic
`availability_pressure_v1` rule over finalized H5 windows.

At the September 18, 2026 pre-H4 audit, the worktree and origin/main matched.
That audit preserved existing Bronze data and its checkpoint. H4 still does
not migrate data or cut over the aggregate Silver table.

Milestones 2 through 5 implement these paths:

```text
Ratchet → Redpanda → Spark Structured Streaming → Delta Lake Bronze
                                                     ├→ H3 historical aggregate Silver
                                                     └→ H4 event Silver + quarantine
                                                           └→ H5 resource-window metrics
                                                                 └→ SQL pressure report
```

Nexa consumes the topic as an independent consumer. It stores one append-only
Bronze row per Kafka record, preserving the original JSON value and the Kafka
metadata needed for traceability. The historical H3 aggregate service reads
Bronze as a separate streaming query and writes window aggregates after basic
validation; it never changes Bronze. Its window state is bounded, but its
checkpoint-scoped event-ID state is not durable business uniqueness. H4 adds a
separate event-level Silver path below; H5 reads its typed, validated,
business-deduplicated events.

## Requirements

- Docker and Docker Compose
- An external Docker network named `ecosistema-network`
- Redpanda reachable as `redpanda:29092` from that network

The Spark container uses the existing baseline image:

| Component | Version |
|---|---|
| Apache Spark | 3.5.8 |
| Scala | 2.12 |
| Java | 17.x |
| Python | 3.10.x |
| Delta Lake | 3.3.0 |
| Spark Kafka connector | 3.5.8 |

Delta Lake 3.3.x supports Spark 3.5.x. Spark 3.5.8 documents the Kafka
connector artifact used here, and Redpanda exposes a compatible Kafka protocol.
The dependencies are downloaded by `spark-submit` at startup and cached in
the container's temporary `/tmp/.ivy2` directory.

## Local storage permissions

The Compose file includes a one-shot `spark-bronze-init` service. It runs as
root only long enough to create the Bronze, both Silver outputs, the
quarantine output, and their checkpoint directories, assign them to UID/GID
`185`, and set mode `0755`. It does not delete, replace, or initialize existing
Delta tables or checkpoints.

The `spark-bronze` service still runs as the image's default `spark` user. No
manual `chmod 777` or permanent root execution is required. The initializer is
rerun safely when the Compose service starts again.

## Start Redpanda

Nexa's Compose expects the external network to exist:

```bash
docker network inspect ecosistema-network >/dev/null 2>&1 || docker network create ecosistema-network
```

With the current Ratchet infrastructure Compose, start Redpanda from the
Ratchet repository and connect its running container to Nexa's network:

```bash
docker compose -f ../Ratchet-Payments-Engine/infra/docker-compose.yml up -d redpanda
docker network connect --alias redpanda ecosistema-network ratchet-redpanda
```

The second command is needed because the current Ratchet Compose does not
declare `ecosistema-network`. If the Redpanda container is recreated, repeat
the network connection. Nexa does not modify Ratchet.

Check broker availability and create the topic when setting up a local test:

```bash
docker exec ratchet-redpanda rpk cluster info
docker exec ratchet-redpanda rpk topic create reservation.events.v1 --partitions 1 --replicas 1
```

If the topic already exists, the create command can be skipped.

## Validate the Compose and Milestone 1

```bash
docker compose config --quiet
docker compose pull spark-smoke-test
docker compose up --abort-on-container-exit --exit-code-from spark-smoke-test spark-smoke-test
```

Successful output includes:

```text
NEXA_SMOKE_TEST_OK spark=3.5.8 python=3.10.x java=17.x master=local[2] count=1
```

## Run Bronze ingestion

Start the continuous Spark query in the background:

```bash
docker compose config --quiet
docker compose up -d spark-bronze
docker compose logs -f spark-bronze
```

This startup does not require a pre-existing `data/` directory. Docker
may create the bind-mount root as `root:root`; `spark-bronze-init` prepares its
permissions before Spark starts writing.

The consumer subscribes only to `reservation.events.v1`, uses `redpanda:29092`,
and starts at `latest` only when the checkpoint is new. The Spark checkpoint
then controls subsequent progress.

## Bronze layout

The host directories are bind-mounted so they survive container restarts:

```text
data/
├── bronze/                  # Delta table data and _delta_log
├── silver/                  # Historical aggregate Delta table
├── silver_events/           # Durable event-level Silver Delta table
├── quarantine_events/       # Invalid/conflicting Bronze publications
├── gold/windows/             # H5 resource-level window metrics
└── checkpoint/
    ├── bronze/              # Bronze Spark checkpoint
    ├── silver/              # Historical aggregate checkpoint
    ├── silver_events/       # Event-level Silver checkpoint
    └── window_metrics/      # H5 metrics checkpoint
```

`data/` is generated local state and is ignored by Git.

Bronze has exactly these columns:

| Column | Type | Meaning |
|---|---|---|
| `key` | `STRING` | Original Kafka message key, normally Ratchet's `resourceId` |
| `value` | `STRING` | Original JSON payload, preserved without Silver transformations |
| `topic` | `STRING` | Kafka topic |
| `partition` | `INT` | Kafka partition |
| `offset` | `LONG` | Kafka offset within the partition |
| `timestamp` | `TIMESTAMP` | Kafka record timestamp |

No business deduplication is performed in Bronze. `eventId`, `eventType`, and
`holdId` remain inside the raw JSON value for later layers.

## Run event-level Silver

This is the current event-quality path. Start Bronze first, then start the
separate event-level service:

```bash
docker compose up -d spark-bronze
docker compose up -d spark-silver-events
docker compose logs -f spark-silver-events
```

The service reads the committed Bronze Delta table, not Kafka directly. Its
checkpoint is `data/checkpoint/silver_events`, and its outputs are:

- `data/silver_events`: one accepted row per retained `eventId`;
- `data/quarantine_events`: invalid or conflicting publications, with the raw
  Bronze fields, source coordinates, and a stable reason.

Event-level Silver validates the complete Ratchet contract for the five
supported event types. It checks JSON object shape, scalar types, version,
UUIDs, the Kafka-key/resource relationship, UTC timestamps, holder references,
and each event's payload. `RESERVATION_REJECTED` is valid without a `holdId`.
Compatible additional fields are allowed. Original JSON remains in Bronze.

Ratchet serializes Java `Instant` values with whole seconds or 3, 6, or 9
fractional digits. Event-level Silver accepts that precision and equivalent
UTC spellings, and stores Spark timestamp columns at their documented
microsecond precision. For instants exactly representable at microsecond
precision, `canonical_json` keeps the H4 legacy form: no fraction for whole
seconds and six fractional digits otherwise. Only genuinely sub-microsecond
values use nine fractional digits, so exact nanosecond differences remain
visible without turning retained H4 rows into false conflicts. A value just
over the five-minute Nexa clock policy is rejected even when the difference is
one nanosecond. This policy compares with the persisted Kafka timestamp, not
the current processing clock.

`availableUnits` follows Ratchet's signed Java `int` range of
`-2147483648` through `2147483647`; a rejected event must also have
`availableUnits <= 0`. Out-of-range values are quarantined before Spark
serialization, so a valid Silver row cannot lose this required value.

The job has no watermark. A valid old event remains eligible for event-level
Silver. Watermarks belong to a later metrics query that may bound window state;
they do not provide permanent business deduplication.

Valid events are deduplicated by `eventId` against all retained event Silver.
Existing accepted content wins. For an unseen ID, candidates are ordered by
Kafka timestamp, topic, partition, and offset. Equivalent JSON with different
whitespace or key order is one event. Different contractual content for one
`eventId` is quarantined. Different event IDs sharing a `holdId` remain
separate events.

Silver and quarantine are separate Delta tables. The job writes both from one
`foreachBatch` writer and propagates failures. Delta does not provide one
atomic transaction across the two tables; a retry converges because both
writes are insert-only MERGE operations. Quarantine is idempotent by
topic/partition/offset during one topic lifetime. Keep the Silver table to
keep its uniqueness guarantee, and do not mix a recreated topic into the same
quarantine dataset.

This job does not change the historical aggregate job. It also does not check
whether a lifecycle sequence makes business sense; that belongs to later
anomaly rules.

The guarantees above are code and contract guarantees. The temporary local
tests demonstrate validation, precision handling, deterministic selection,
split snapshots, same-checkpoint recovery, failure propagation between the two
writes, replay after both writes, and idempotent convergence. They do not
demonstrate physical disk loss, sustained load, multiple partitions, or a
complete HTTP-to-Bronze Ratchet path.

## Run resource-level window metrics (H5)

H5 reads only H4's committed `data/silver_events` Delta table. Start Bronze and
event-level Silver; then start the metrics service:

```bash
docker compose up -d spark-bronze spark-silver-events
docker compose up -d spark-window-metrics
docker compose logs -f spark-window-metrics
```

H5 uses a live-only starting boundary. On its first start, it reads the
current committed Silver version, stores the first version after that
snapshot in `data/checkpoint/window_metrics.starting_version.json`, and starts
there when that version exists. For example, if the current Silver version is
10, H5 records version 11. Until version 11 exists, H5 waits without changing
the saved boundary. Once it exists, H5 starts with exactly version 11; it does
not replace the boundary with a new `latest` value. On restart, it reuses the
stored boundary; the same checkpoint still restores source progress and
unfinished window state. This prevents a failed first batch or a commit during
startup from causing H5 to skip an event. The sidecar is part of the H5
checkpoint state and must stay with it.
If checkpoint state exists without the sidecar, H5 fails instead of silently
choosing a new boundary. This is a live-only policy, not a historical
backfill.

H5 groups H4 events into five-minute UTC tumbling windows `[start, end)` by
`resourceId`, using `occurredAt` as event time and a five-minute watermark.
Rows are appended after their windows are finalized. With this one-input
query, event-time progress from any resource can advance finalization for
other resources. A quiet stream may leave a window open; waiting on the wall
clock alone does not advance event time. A valid event that is too late for
H5 remains in H4 Silver but does not change finalized metrics. Delta
updates/deletes in the source are not silently skipped; the query uses the
default failure behavior described in the [Delta streaming documentation](https://docs.delta.io/delta-streaming/).

The output is the append-only Delta table `data/gold/windows`:

| Column | Type | Meaning |
|---|---|---|
| `window_start`, `window_end` | `TIMESTAMP` | UTC five-minute window boundaries |
| `resource_id` | `STRING` | Ratchet resource |
| `created_count` | `LONG` | `RESERVATION_HOLD_CREATED` events |
| `confirmed_count` | `LONG` | `RESERVATION_CONFIRMED` events |
| `released_count` | `LONG` | `RESERVATION_RELEASED` events |
| `expired_count` | `LONG` | `RESERVATION_EXPIRED` events |
| `rejected_count` | `LONG` | `RESERVATION_REJECTED` events |
| `attempt_count` | `LONG` | Exact sum of created and rejected events |
| `approx_distinct_holders` | `LONG` | Approximate distinct literal `holderRef` values among created and rejected events together |

Lifecycle-only windows keep their lifecycle counts and have zero attempts and
zero attempt holders. The holder estimate uses Spark's native approximate
distinct aggregation with `rsd = 0.05`; this is an error parameter, not a
guarantee that each result is within 5% of the exact count. All five event
counts and `attempt_count` are exact. H5 does not calculate a success rate or
add anomaly flags.

Use one active H5 writer with `data/checkpoint/window_metrics`. Keep that
checkpoint with the output table when restarting; do not reuse an H3 or H4
checkpoint. The job logs native query progress for watermark, state, and rows
dropped after the watermark. The Compose initializer creates the new paths
with the existing non-root UID/GID `185` permissions.

## Read the availability-pressure report

After H5 has written a committed metrics table, run:

```bash
docker compose run --rm -T --no-deps spark-gold-report
```

The command prints one JSON object per finalized resource/window after Spark's
startup messages. Each invocation reads the current Delta snapshot. It includes
the H5 metrics, `rule_id`, `min_attempts` (20), `min_rejection_rate` (0.5),
`rejection_rate`, and `availability_pressure`. The flag is true when there are
at least 20 attempts and at least half were rejected. Attempts are created holds
plus insufficient-availability rejections. With zero attempts the rate is null
and the flag is false. This is a fixed demo threshold, with no production
calibration or claim of fraud or causality.

The flag compares integer counts using decimal arithmetic, avoiding overflow and
floating-point rounding at the threshold. The displayed rate uses a double.
The command sorts by window start and resource, scans the finalized metrics
history, and exits. Its memory and runtime therefore depend on retained history.
It uses the existing Spark 3.5.8 / Delta 3.3.0 stack, with no separate SQL database.
Spark SQL and Delta batch reads are documented in the
[Spark guide](https://spark.apache.org/docs/3.5.8/sql-programming-guide.html) and
[Delta 3.3.0 source documentation](https://github.com/delta-io/delta/blob/v3.3.0/docs/source/delta-batch.md).

The report service mounts only `data/gold/windows`, read-only, runs as the
image's Spark user, disables Spark UI, and publishes no ports. It uses the
default Docker bridge to resolve the pinned Maven dependencies at startup.
It fails if the metrics directory or committed Delta table is missing. An empty
committed table produces no report rows. The `report` profile keeps this finite
command out of normal `docker compose up` startup.

## Historical Milestone 3 aggregate

Start Bronze first. Silver waits for the Bronze Delta log before starting, so
the two services can also be started together after the initializer exists:

```bash
docker compose up -d spark-bronze
docker compose up -d spark-silver
docker compose logs -f spark-silver
```

Silver reads the existing Bronze snapshot and later Delta commits through
`readStream`; it does not consume Kafka and it never updates or deletes Bronze.
The same Silver checkpoint must stay with the Silver table across restarts.

Silver parses the JSON with an explicit schema and accepts `eventVersion = 1`
and the five Ratchet event types. All required top-level fields must be
present; `holdId` is required except for `RESERVATION_REJECTED`, which is a
valid Ratchet event without one. Invalid rows remain available in Bronze and
are reported by the Silver query's console warning stream. There is no
rejected-data table in this milestone.

This is basic validation, not full enforcement of the Ratchet contract: UUID
format, Kafka key/resource consistency, JSON scalar types, explicit timestamp
timezone, complete per-type payloads, and excessive future event times are not
yet checked. In particular, a far-future `occurredAt` can advance the watermark
and cause later input to be treated as late. Do not treat these aggregates as
production-ready anomaly inputs.

Both streaming queries are supervised: a failure in either the aggregate sink
or the invalid-event console stream propagates and stops the job. The console
stream has no persistent checkpoint and can repeat warnings after a restart;
Bronze, not the console output, is the durable invalid-event evidence.

The Silver output is an append-only Delta table with these columns:

| Column | Meaning |
|---|---|
| `window_start`, `window_end` | Five-minute tumbling event-time window |
| `event_type` | Valid Ratchet event type |
| `event_count` | Accepted events after checkpoint-scoped `eventId` deduplication |
| `distinct_users` | Approximate distinct `holderRef` count using HLL, `rsd = 0.05` |

The query uses `occurredAt` as event time and a five-minute watermark. A late
event inside that bound can update an open window; an event arriving after the
window has been finalized is dropped by Spark's bounded state. HLL saves memory
for the user estimate; it is not the event deduplication mechanism.

`dropDuplicates(["eventId"])` retains IDs across batches for the lifetime of
the checkpoint; the watermark does not evict those IDs because event time is
not part of this operator's key. State therefore grows with distinct IDs even
after old windows close. This is not durable business uniqueness independent
of the checkpoint, nor does it detect conflicting payloads for the same ID.
See Spark's [streaming deduplication documentation](https://spark.apache.org/docs/3.5.8/structured-streaming-programming-guide.html#streaming-deduplication).

The initial Bronze snapshot is not guaranteed to arrive in event-time order.
The previously supplied `withEventTimeOrder` option is not implemented by the
pinned OSS Delta 3.3.0 reader; it has been removed rather than presented as a
safety guarantee. A snapshot spanning multiple batches can interact with the
watermark, so the existing small-snapshot test does not establish complete
historical aggregation. See the pinned [Delta reader options](https://github.com/delta-io/delta/blob/v3.3.0/spark/src/main/scala/org/apache/spark/sql/delta/DeltaOptions.scala).

The table groups by window and event type, not resource, and does not persist
curated individual events. Changing this layout or the stateful operators
requires an explicit migration with separate output/checkpoint paths; do not
delete or reuse the current checkpoint to make a changed query start.

## Inspect Bronze

The following command reads the Delta table by path and extracts `eventId` only
for inspection; the ingestion job does not add it as a Bronze column:

```bash
docker compose exec spark-bronze \
  /opt/spark/bin/spark-sql \
  --master local[2] \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8,io.delta:delta-spark_2.12:3.3.0 \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
  --conf spark.ui.enabled=false \
  -e "SELECT topic, partition, offset, key, get_json_object(value, '$.eventId') AS event_id, value FROM delta.\`/opt/nexa/data/bronze\` ORDER BY partition, offset"
```

When the topic already contains unrelated records, verify a controlled test
using `topic + partition + offset` or a known `eventId`, not a global row count.

## Restart behavior

Stop and start the consumer without deleting `data/`:

```bash
docker compose stop spark-bronze
docker compose up -d spark-bronze
```

The one-shot permission initializer runs again, while the existing Delta table
and Spark checkpoint remain in place.

On the first query, `startingOffsets=latest` avoids an implicit historical
backfill. After the first successful batches, Spark resumes from the
checkpoint at `data/checkpoint/bronze`; `startingOffsets` does not reset an
existing checkpoint. The Delta data and checkpoint must be kept together.

There are three different duplicate-related cases:

1. A micro-batch can be re-read or retried after a failure. With the same
   Structured Streaming query and checkpoint, the native Delta sink uses its
   transaction log together with streaming progress to make the commit
   idempotent; a re-read is not automatically a second Bronze row. Delta
   documents exactly-once processing for its native streaming sink in its
   [streaming documentation](https://docs.delta.io/delta-streaming/). This
   session did not force a crash at that boundary, so this is a documented
   sink property, not a locally demonstrated crash guarantee.
2. A producer can publish the same business event more than once. Those are
   different Kafka records with different offsets. The Delta sink sees two
   input records, and Bronze intentionally preserves both because it performs
   no business deduplication.
3. Two different lifecycle events for the same hold can share a `holdId` while
   having different `eventId` values. They are distinct business events, not
   delivery retries.

The implementation therefore relies on the native Delta sink's commit
semantics for a repeated batch, while making no global exactly-once or
business-uniqueness promise. Bronze retains raw evidence and defers business
deduplication to a later layer.

## Tests and boundaries

The local projection test can run with the existing Spark image:

```bash
docker run --rm -v "$PWD:/workspace:ro" \
  apache/spark:3.5.8-scala2.12-java17-python3-ubuntu \
  /opt/spark/bin/spark-submit /workspace/streaming/test_bronze_ingest.py
```

Silver's unit and Delta streaming tests use the same Spark image. The
integration test also resolves the pinned Delta package:

```bash
docker run --rm -v "$PWD:/workspace:ro" \
  apache/spark:3.5.8-scala2.12-java17-python3-ubuntu \
  /opt/spark/bin/spark-submit --master local[2] \
  /workspace/streaming/test_silver_aggregate.py

docker run --rm -v "$PWD:/workspace:ro" \
  apache/spark:3.5.8-scala2.12-java17-python3-ubuntu \
  /opt/spark/bin/spark-submit --master local[2] \
  --packages io.delta:delta-spark_2.12:3.3.0 \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
  /workspace/streaming/test_silver_stream.py
```

The event-level Silver checks are:

```bash
docker run --rm -v "$PWD:/workspace:ro" \
  apache/spark:3.5.8-scala2.12-java17-python3-ubuntu \
  python3 /workspace/streaming/test_silver_ingest.py

docker run --rm -v "$PWD:/workspace:ro" \
  apache/spark:3.5.8-scala2.12-java17-python3-ubuntu \
  /opt/spark/bin/spark-submit --master local[2] \
  --py-files /workspace/streaming/silver_ingest.py \
  --packages io.delta:delta-spark_2.12:3.3.0 \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
  /workspace/streaming/test_silver_ingest_stream.py
```

H5's aggregation and streaming tests use temporary Delta tables and
checkpoints; they do not touch `data/`:

```bash
docker run --rm -v "$PWD:/workspace:ro" \
  apache/spark:3.5.8-scala2.12-java17-python3-ubuntu \
  /opt/spark/bin/spark-submit --master local[2] \
  /workspace/streaming/test_window_metrics.py

docker run --rm -v "$PWD:/workspace:ro" \
  apache/spark:3.5.8-scala2.12-java17-python3-ubuntu \
  /opt/spark/bin/spark-submit --master local[2] \
  --py-files /workspace/streaming/silver_ingest.py \
  --packages io.delta:delta-spark_2.12:3.3.0 \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
  /workspace/streaming/test_window_metrics_stream.py
```

Also run `docker compose config --quiet` and `git diff --check`. H5 tests cover
window boundaries, event counts, holder approximation, event-time ordering
and lateness, the exact saved startup boundary and its race, quiet windows,
checkpoint recovery, source changes, and duplicate H4 publications. Existing
regressions cover contract cases, timestamp precision and retained-legacy
canonical compatibility, duplicates, conflicts, equivalent JSON, old events,
split snapshots, retries
after partial output, restart with the same checkpoint, and committed-source
readiness. Tests use temporary Delta directories and do not modify the real
`data/` tables.

The new service keeps the image's non-root Spark user. Verify the effective
UID on a fresh local setup with:

```bash
docker compose run --rm --no-deps --entrypoint id spark-silver-events -u
docker compose run --rm --no-deps --entrypoint id spark-window-metrics -u
```

The expected UID is `185`.

Milestones 2 and 3 include the continuous Kafka-to-Delta Bronze path, the
historical aggregate experiment, persistent storage, checkpoint recovery,
bounded event-time aggregation, and the Milestone 1 smoke test. Milestone 4
adds event-level Silver and quarantine; Milestone 5 adds resource-level
window metrics. The report adds one deterministic availability-pressure signal.
The v1 scope ends at the local SQL report.

## Finite closeout checks

The report test covers both rule thresholds, zero attempts, signed-long limits,
empty tables, later Delta commits, source preservation, and the JSON command.
The full pipeline test uses 514 Kafka records across three partitions, including
ten duplicate publications, one invalid JSON publication, and one conflicting
event ID. It verifies 502 accepted events, two quarantine records, two finalized
resource windows, and recovery using the same checkpoints.

Run these checks from the Nexa repository. The broker below is disposable and
publishes no host ports. Use a fresh broker for each campaign:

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
nexa_check /workspace/streaming/test_gold_report.py
nexa_check /workspace/streaming/test_pipeline.py nexa-verification-broker:9092
nexa_check /workspace/streaming/test_window_metrics_stream.py
```

Successful checks print `NEXA_GOLD_REPORT_TESTS_OK`, `NEXA_PIPELINE_TEST_OK`,
and `NEXA_WINDOW_METRICS_STREAM_TESTS_OK`. If the broker is still starting,
repeat `rpk cluster info` before creating the topic. The Spark checks use
temporary paths inside their disposable containers. The snapshot partition
setting above only speeds up the small verification tables.

For HTTP-origin events, first run Ratchet's existing isolated demo as documented
in its `load-tests/README.md`, using a locally built Cypher JAR and a new output
directory. Its `report.json` identifies the retained synthetic `broker_volume`.
After the demo exits, attach that volume to a temporary broker on the verification
network, with no host ports:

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

Set `NEXA_DEMO_BROKER_VOLUME` to that exact synthetic volume before running the
command. This test deliberately consumes the isolated demo topic from its
earliest retained offset. It preserves the HTTP payloads and original Kafka
coordinates, validates the observed event types, and compares finalized streaming
metrics with a batch reference. A synthetic clock record is inserted only into
temporary Silver to advance the watermark and close all HTTP windows. The
clock window stays open and is excluded from the compared report. Success
prints `NEXA_RATCHET_PIPELINE_TEST_OK`.

When finished, remove only the verification containers and network:

```bash
docker rm -f nexa-verification-broker nexa-ratchet-verification
docker network rm nexa-verification
```

These are finite correctness and recovery checks. Their record count and CPU/RAM
caps do not establish sustained throughput, a maximum supported load, or disk-loss
recovery. Retained Silver IDs and Delta history continue to grow with input.
