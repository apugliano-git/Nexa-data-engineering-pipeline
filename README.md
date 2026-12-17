# Nexa

Nexa turns reservation events into a report that helps an operator see which
resources had a high share of requests rejected for insufficient availability.
Each result covers a five-minute UTC window. Raw Kafka records are retained in
Delta so a developer can trace the counts back to their source.

```text
Ratchet → Redpanda/Kafka → Bronze → event Silver → window metrics → SQL report
                                         └→ quarantine
```

The Nexa implementation defines event validation, canonical deduplication,
quarantine, the startup boundary for live metrics, and the SQL pressure rule.
[Ratchet](https://github.com/apugliano-git/Ratchet-Payments-Engine) produces the
reservation events. Redpanda carries them, Spark executes the streaming queries,
and Delta Lake stores their results.

## See a result

The [finite pipeline test](streaming/test_pipeline.py) publishes synthetic
events across three Kafka partitions. It checks 514 Bronze records, 502 accepted
Silver events, two quarantine records, and two finalized resource windows after
a restart using the same checkpoints.

| Synthetic resource | Attempts | Rejected | Rejection rate | Availability pressure |
| --- | ---: | ---: | ---: | --- |
| A | 250 | 150 | 60% | Yes |
| B | 250 | 50 | 20% | No |

The table shows the test assertions using short resource labels. The demo rule
flags at least 20 attempts with a rejection rate of at least 50%. Attempts are
created holds plus insufficient-availability rejections. The thresholds are
fixed demo values.

## Try it locally

With Docker, Docker Compose 2.23.1 or later, Python 3, GNU `timeout`, and access to container
registries and Maven Central, run from the repository root:

```bash
./verify.sh test_pipeline.py
```

Expect `NEXA_PIPELINE_TEST_OK` with the asserted row counts. The runner creates a
disposable broker, uses synthetic data, and writes its logs under `/tmp`. The
synthetic check needs no Ratchet checkout, credentials, or cloud account. Run
`./verify.sh` for the full synthetic suite.

## Read the implementation

| Stage | Design choice | Verification |
| --- | --- | --- |
| [Bronze](streaming/bronze_ingest.py) | Preserve each publication and its Kafka coordinates so source duplicates remain traceable. Stop on a recreated topic instead of skipping events. | [Bronze tests](streaming/test_bronze_ingest.py) |
| [Event Silver](streaming/silver_ingest.py) | Retain the first accepted content for an event ID. Keep conflicts and future-dated events in quarantine, and make retries converge even if Silver commits first. | [Silver recovery tests](streaming/test_silver_ingest_stream.py) |
| [Window metrics](streaming/window_metrics.py) | Persist a live-only Silver boundary and finalize resource windows using event time and a five-minute watermark. | [Window recovery and lateness tests](streaming/test_window_metrics_stream.py) |
| [SQL report](streaming/gold_report.py) | Read the committed metrics and compare the pressure threshold with exact integer counts. | [Gold threshold tests](streaming/test_gold_report.py) |

## Scope

Nexa is a local, single-host pipeline with one writer per table/checkpoint. A
quiet stream can leave recent windows open. Events that arrive too late for a
finalized window remain in Silver. Use synthetic identities for demos because
Bronze and quarantine retain raw input.

The [run and verification guide](docs/running-nexa.md) covers Compose, stack
versions, recorded load results, storage and recovery limits, and the optional
Ratchet/Cypher HTTP integration. Live operation needs a compatible Kafka
producer and broker. The historical HTTP replay needs a retained synthetic
broker volume from the local Ratchet/Cypher demo.
