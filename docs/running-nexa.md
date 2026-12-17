# Running and verifying Nexa

[Project overview](../README.md)

## Live pipeline requirements

- Docker, and Docker Compose 2.23.1 or later.
- If `id -u` or `id -g` is not `1000`, write your IDs to `.env` first. `UID` is a
  shell variable that Compose cannot see:

  ```bash
  printf 'NEXA_UID=%s\nNEXA_GID=%s\n' "$(id -u)" "$(id -g)" > .env
  ```

- Redpanda reachable as `redpanda:29092` on `ecosistema-network`. Set
  `NEXA_KAFKA_BROKER` in `.env` for another address.
- Ratchet publishes to `reservation.events.v1`, with `resourceId` as the key.

The pinned stack is Spark 3.5.8, Scala 2.12, Java 17, Python 3.10, Delta Lake
3.3.0, and the Spark Kafka connector 3.5.8, using `local[2]`. Maven dependencies
are resolved at startup and cached inside each container under `/tmp/.ivy2`.

Spark settings live in
[`streaming/spark-defaults.conf`](../streaming/spark-defaults.conf). Compose and
`verify.sh` both mount that file, so the checks measure the operational settings.
It uses two shuffle partitions for two cores. A window-metrics checkpoint created
with another value keeps that value.

Nexa consumes Ratchet's topic independently. The internal pipeline reads Kafka
and Delta. The synthetic checks below create their own broker and data. Docker
needs access to the local daemon and network access to container registries and
Maven Central when dependencies are uncached.

## Start the pipeline

Prepare the shared network:

```bash
docker network inspect ecosistema-network >/dev/null 2>&1 || docker network create ecosistema-network
```

For the sibling [Ratchet repository](https://github.com/apugliano-git/Ratchet-Payments-Engine),
first configure its required database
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

The smoke check prints `NEXA_SMOKE_TEST_OK`. Before controlled traffic, wait for
`NEXA_BRONZE_SOURCE_READY` in the Bronze logs. On an empty Silver source, send
one authorized warm-up event, then wait for `NEXA_WINDOW_BOUNDARY_READY` in the
window-metrics logs. That second marker proves the live-only boundary is saved.
Events published after both markers are eligible for the metrics query, subject
to its event-time policy. The warm-up may appear in metrics if it commits after
the boundary was saved. On a new checkpoint, Bronze starts at Kafka's latest
offsets. Existing checkpoints restore their saved progress.

The Spark services run with your UID and GID, `1000:1000` unless `.env` says
otherwise, so you can read `data/` without `sudo`. The one-shot initializer gives
`data/` to that user with mode `0750`, which keeps other accounts out. It also
takes over files that earlier releases left with UID `185`. It runs as root
because only root can change ownership, and it has no network. Spark UI
is disabled and driver sockets bind to container loopback for `local[2]`.
Each container drops every Linux capability, cannot gain privileges, and is limited
to 3 GiB of memory and 30 MB of logs. The initializer keeps only the three
capabilities that changing ownership needs. Silver and window metrics mount their input tables read-only.
The streaming services restart by themselves after a failure, a host reboot, or a
broker outage, and continue from their checkpoints. `docker compose stop` keeps
them stopped. A service that keeps restarting has a persistent error, so read its
logs.
Existing tables and checkpoints are preserved. Silver waits for committed Bronze,
and metrics wait for event Silver and their saved live-only starting version.

## Read the report

For a controlled demo, publish a valid event whose event time is more than
five minutes past the end of the window you want to see. Let Bronze, Silver, and
metrics process it, then read the finalized report:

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

The report mounts only the metrics table, read-only, runs as your user, disables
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
and keep the window metrics sidecar with its checkpoint. Use one writer per table/checkpoint.
Restart without deleting state:

```bash
docker compose stop spark-bronze spark-silver-events spark-window-metrics
docker compose up -d spark-bronze spark-silver-events spark-window-metrics
```

### Recover from a recreated topic or expired events

A recreated Kafka topic, or a broker that lost its storage, starts again at offset 0.
The saved offsets then name other events. Before it opens the stream, Bronze compares
the last event that it saved from each partition with Kafka. If they differ, Bronze
stops with `Kafka topic ... was recreated` and repeats that message on each restart.
Nothing is skipped meanwhile.

If Bronze was down for longer than Kafka keeps events, Spark stops with
`Some data may have been lost`. Kafka has already deleted the events between the saved
offset and its oldest one, so a restart cannot recover them.

In both cases, start again with separate data:

```bash
docker compose down
mv data data-before-topic-change
NEXA_STARTING_OFFSETS=earliest docker compose up -d spark-bronze spark-silver-events spark-window-metrics
```

`earliest` applies only to a new Bronze checkpoint, and reads what the new topic
already holds. The old tables stay in the moved directory, which Git ignores. Window
metrics begin after the first Silver commit, so they can omit the first replayed
events. The comparison runs at startup. It cannot compare an event that Kafka's
retention or compaction already removed.

**Bronze** preserves one raw row per Kafka publication, including `key`, `value`,
`topic`, `partition`, `offset`, and Kafka `timestamp`. Producer duplicates remain
as separate evidence. Native Delta streaming commit semantics cover replay with
the same query/checkpoint. This does not establish global exactly-once delivery.

**Event Silver** validates the five Ratchet event types, version, JSON scalar
shape, UUIDs, Kafka key/resource consistency, explicit UTC timestamps, holder
reference, and type-specific payloads. REJECTED is valid without `holdId`, requires
`requestedUnits = 1`, and requires signed-Java-int `availableUnits <= 0`.
Compatible additional JSON fields remain available in Bronze. Undecodable UTF-8,
JSON exceeding the decoder recursion limit, and unpaired Unicode surrogates in
holder references are quarantined. Raw key/value/timestamp columns stay in native
Spark storage. Inspect `hex(cast(value AS BINARY))` to recover exact bytes from a
malformed UTF-8 publication. Kafka timestamps outside Python's years 1–9999 are
quarantined with their original timestamp retained in Spark.

Java Instant precision through nanoseconds is accepted. Spark stores typed
columns at microsecond precision, while canonical content retains differences
below that precision. Existing microsecond canonical values retain their legacy
form. For values near the start of year 1, cast timestamps to text in Spark
before collecting them into Python. PySpark can fail when converting those
values to naive Python datetimes. Events over five minutes ahead of their
persisted Kafka timestamp are
quarantined. A producer with a wrong clock can shift both values, so Silver also
quarantines events dated over five minutes ahead of the Nexa host's clock, with the
reason `occurred_at_in_future`. One accepted future event would advance the metrics
watermark and make every correct event late. Keep the host clock synchronized: a
clock that runs more than five minutes slow quarantines correct events. A batch
retried after a partial write uses the time of the retry.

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

Run the complete verification campaign from the repository root:

```bash
./verify.sh
```

The host needs Python 3, Docker Compose, and GNU `timeout`. The runner creates its
own three-partition broker, network, and temporary Ivy cache volume. It publishes
no host ports, mounts only `streaming/` read-only, gives each Spark check two CPUs and 3 GiB,
and removes its containers/network/cache on exit. Each check has a 15-minute
process deadline with a 15-second kill grace period. Diagnostic logs remain in
the printed `/tmp/nexa-verification.*` directory. The Spark checks run with your UID
and GID, like the Compose services.

For a shorter check, select tests from the synthetic suite by basename. The finite pipeline and load checks
use synthetic fixtures and do not need Ratchet or Cypher:

```bash
./verify.sh test_gold_report.py test_pipeline.py test_pipeline_load.py
```

The [GitHub Actions workflow](../.github/workflows/verify.yml) runs every
synthetic check on standard Linux runners, split into four parallel jobs.

The default campaign includes Bronze, event Silver, its recovery/poison-record
cases, window metrics, Gold, the Kafka pipeline and load checks, and historical
aggregate compatibility. Writer checks reject endpoints other than the isolated
`nexa-verification-broker:9092` address. Their lag measurement accounts for offsets
already present in that test broker. Row-count and window assertions retain
multiplicity so duplicate metrics fail the campaign.

The fixed-rate check shares one Spark session and container across its three
queries and producer. Operational Compose uses three independent services.
It targets 1,200 publications at 10 per second over two minutes and checks a
three-minute drain budget. It reports the observed rate, drain time, sampled
Bronze lag, and container memory peak where cgroup v2 exposes it. These resource
measurements apply to the test topology.

### Local synthetic run on November 28, 2026

The [finite pipeline check](../streaming/test_pipeline.py) verified 514 Bronze
records, 502 accepted events, two quarantine records, and two finalized
windows after restarting from the same checkpoints. The run took 182.1 seconds.

The [fixed-rate check](../streaming/test_pipeline_load.py) used the 3 GiB Spark
container and reported the following:

| Measurement | Result |
| --- | ---: |
| Publications in 120 seconds | 1,200 (10/s) |
| Unique input events / duplicates / invalid publications | 1,081 / 108 / 11 |
| Drain time before the final clock event | 45.8 s |
| Peak sampled Bronze lag | 229 records |
| Container memory peak | 2,038,743,040 bytes |
| Finalized windows checked | 20 |

The runner prints these measurements under `NEXA_PIPELINE_TEST_OK` and
`NEXA_LOAD_TEST_OK`. These are local results from one finite input mix.

### Previously recorded local runs

The following measurements were transcribed from earlier local campaigns. The
original logs are outside this repository. The linked tests encode the input
mix and assertions so visitors can generate a fresh report.

On November 20, 2026, the [fixed-rate check](../streaming/test_pipeline_load.py) processed 1,200 publications in 120 seconds,
including 1,081 unique input events, 108 duplicates, and 11 invalid publications.
It drained in 23.8 seconds and verified 20 finalized windows. The container
reached its then-configured 2 GiB memory cap. That run established no memory
headroom.

On November 22, 2026, the same input mix passed under the current 3 GiB cap,
draining in 29.5 seconds with 20 finalized windows. Sampled Bronze lag peaked at
175 records and cgroup memory at 1,908,736,000 bytes. This is another finite
measurement, not a maximum-throughput or long-running capacity guarantee.

The [finite pipeline check](../streaming/test_pipeline.py) verifies 514 publications, 502 accepted events, two
quarantine records, two finalized windows, and same-checkpoint restart. Regression
checks also cover malformed sidecars, invalid UTF-8, decoder-depth failures,
nanosecond precision and early years, maximum Python timestamps, Spark timestamps
outside Python's range, and retries after partial writes.

The November 22 audit also ran the three Compose streaming services against a
disposable broker and fresh storage. Of 26 post-start publications, Bronze kept
all 26, Silver retained 22 unique valid events, and quarantine retained three
malformed publications. A pre-start event was excluded at the new checkpoint's
latest offsets. The report flagged the expected 20-attempt, 50%-rejected window.
Peer-container probes could not reach Spark UI or any of the three driver RPC
ports. A forced verification timeout left no runner containers, network, or cache
volume. These checks used temporary data; existing project data was preserved.

## Optional HTTP integration

The earlier HTTP campaign used a local Ratchet demo harness and a Cypher JAR.
The public [Ratchet load-test guide](https://github.com/apugliano-git/Ratchet-Payments-Engine/blob/main/load-tests/README.md)
describes k6 scenarios. The isolated harness and its generated broker volume
are local artifacts, so the historical HTTP run requires more than the public
checkouts. Use the synthetic suite above for a checkout-only verification.

If you already have the isolated demo output, set `NEXA_DEMO_BROKER_VOLUME` to
the retained synthetic volume named by `broker_volume` in its `report.json`.
The replay starts a writable broker on that volume. Use it only with disposable
demo data and stop any other broker using that volume first.

```bash
docker volume inspect "${NEXA_DEMO_BROKER_VOLUME:?Set the synthetic volume from report.json}" >/dev/null
docker network create nexa-verification
docker run -d --name nexa-ratchet-verification --network nexa-verification \
  --cpus 1 --memory 768m \
  -v "${NEXA_DEMO_BROKER_VOLUME:?Set the synthetic broker volume from report.json}:/var/lib/redpanda/data" \
  docker.redpanda.com/redpandadata/redpanda:v24.2.7 \
  redpanda start --smp 1 --memory 512M --reserve-memory 0M --overprovisioned \
  --kafka-addr PLAINTEXT://0.0.0.0:9092 \
  --advertise-kafka-addr PLAINTEXT://nexa-ratchet-verification:9092
docker exec nexa-ratchet-verification rpk cluster info
(
  nexa_http_check="nexa-http-check-$$"
  trap 'docker rm -f "$nexa_http_check" >/dev/null 2>&1 || true' EXIT
  timeout --kill-after=15s 900s docker run --rm --name "$nexa_http_check" \
    --network nexa-verification --cpus 2 --memory 3g -v "$PWD/streaming:/workspace/streaming:ro" \
    apache/spark:3.5.8-scala2.12-java17-python3-ubuntu \
    /opt/spark/bin/spark-submit --master 'local[2]' \
    --driver-java-options=-XX:ActiveProcessorCount=2 \
    --py-files /workspace/streaming/silver_ingest.py \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8,io.delta:delta-spark_2.12:3.3.0 \
    --conf spark.ui.enabled=false --conf spark.driver.bindAddress=127.0.0.1 \
    --conf spark.jars.ivy=/tmp/.ivy2 \
    --conf spark.driver.host=127.0.0.1 --conf spark.sql.shuffle.partitions=2 \
    --conf spark.databricks.delta.snapshotPartitions=2 \
    --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
    --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
    /workspace/streaming/test_ratchet_pipeline.py nexa-ratchet-verification:9092
)
```

This check consumes the isolated demo's retained topic from earliest offsets,
preserving the original HTTP payloads and Kafka coordinates. A synthetic clock
record is inserted only into temporary Silver to close all HTTP windows. The
clock window stays open and is excluded from the batch-reference comparison.

In a previously recorded local run on November 20, 2026, 30 HTTP-origin publications produced 30 accepted events and
four verified finalized windows. Observed types were CREATED, CONFIRMED, EXPIRED,
and REJECTED. Unit checks cover RELEASED separately. That campaign reused local
Ratchet/Cypher binaries and passed its ownership, tampered-token, internal-access,
Redis-down expiry, lost-response, database recovery, and broker/process restart
checks. Its 32 concurrent HTTP requests produced 8 admitted holds, 17 stock
rejections, and 7 contention-exhausted responses.

Remove the verification containers and network after the campaign:

```bash
docker rm -f nexa-ratchet-verification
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
