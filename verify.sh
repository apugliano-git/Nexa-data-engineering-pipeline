#!/bin/sh
set -eu

project_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
synthetic_checks="test_silver_ingest.py test_bronze_ingest.py test_silver_ingest_stream.py \
test_window_metrics.py test_window_metrics_stream.py test_gold_report.py \
test_pipeline.py test_pipeline_load.py test_silver_aggregate.py test_silver_stream.py"

if [ "$#" -eq 0 ]; then
    set -- $synthetic_checks
fi
for check in "$@"; do
    case " $synthetic_checks " in
        *" $check "*)
            if [ "${check#* }" = "$check" ] && [ -f "$project_dir/streaming/$check" ]; then
                continue
            fi
            ;;
    esac
    printf 'Unsupported synthetic check: %s\n' "$check" >&2
    exit 2
done

run_dir=$(mktemp -d /tmp/nexa-verification.XXXXXX)
run_name=$(basename "$run_dir" | tr '.' '-')
broker="$run_name-broker"
spark_container="$run_name-spark"
ivy_volume="$run_name-ivy"
image=apache/spark:3.5.8-scala2.12-java17-python3-ubuntu

cleanup() {
    docker rm -f "$spark_container" "$broker" >/dev/null 2>&1 || true
    docker network rm "$run_name" >/dev/null 2>&1 || true
    docker volume rm "$ivy_volume" >/dev/null 2>&1 || true
}
trap 'exit 130' INT
trap 'exit 143' TERM

cd "$project_dir"
printf 'Verification logs: %s\n' "$run_dir"
python3 streaming/test_compose.py
trap cleanup EXIT
docker network create "$run_name" >/dev/null
docker volume create "$ivy_volume" >/dev/null
docker run --rm --name "$spark_container" --user 0 --network none -v "$ivy_volume:/cache" "$image" \
    chown 185:185 /cache
docker run -d --name "$broker" --network "$run_name" \
    --network-alias nexa-verification-broker --cpus 1 --memory 768m \
    docker.redpanda.com/redpandadata/redpanda:v24.2.7 \
    redpanda start --smp 1 --memory 512M --reserve-memory 0M --overprovisioned \
    --kafka-addr PLAINTEXT://0.0.0.0:9092 \
    --advertise-kafka-addr PLAINTEXT://nexa-verification-broker:9092 >/dev/null
ready=false
for attempt in $(seq 1 30); do
    if timeout 5s docker exec "$broker" rpk cluster info >/dev/null 2>&1; then
        ready=true
        break
    fi
    sleep 1
done
if [ "$ready" != true ]; then
    docker logs "$broker"
    exit 1
fi
docker exec "$broker" rpk topic create reservation.events.v1 --partitions 3 --replicas 1

for test in "$@"; do
    set --
    case "$test" in
        test_pipeline.py|test_pipeline_load.py) set -- nexa-verification-broker:9092 ;;
    esac
    printf 'RUN %s\n' "$test"
    if timeout --kill-after=15s 900s docker run --rm --name "$spark_container" \
        --network "$run_name" --cpus 2 --memory 3g \
        -v "$project_dir/streaming:/workspace/streaming:ro" -v "$ivy_volume:/tmp/.ivy2" "$image" \
        /opt/spark/bin/spark-submit --master 'local[2]' \
        --driver-java-options=-XX:ActiveProcessorCount=2 \
        --py-files /workspace/streaming/silver_ingest.py \
        --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8,io.delta:delta-spark_2.12:3.3.0 \
        --conf spark.jars.ivy=/tmp/.ivy2 --conf spark.ui.enabled=false \
        --conf spark.sql.parquet.int96RebaseModeInWrite=CORRECTED \
        --conf spark.driver.bindAddress=127.0.0.1 --conf spark.driver.host=127.0.0.1 \
        --conf spark.databricks.delta.snapshotPartitions=2 \
        --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
        --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
        "/workspace/streaming/$test" "$@" >"$run_dir/$test.log" 2>&1; then
        success=$(sed -n '/^NEXA_.*_OK/p' "$run_dir/$test.log" | tail -n 1)
        if [ -z "$success" ]; then
            tail -n 60 "$run_dir/$test.log" >&2
            exit 1
        fi
        printf '%s\n' "$success"
    else
        tail -n 60 "$run_dir/$test.log" >&2
        exit 1
    fi
done
printf 'NEXA_VERIFICATION_OK\n'
