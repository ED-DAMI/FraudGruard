# FraudGuard Spark Streaming Consumer

T07 consumer for Kafka topic `transactions`. It parses the producer's `0.2-draft` event, validates the original JSON before Spark can discard unknown fields, and routes accepted rows separately from sanitized rejects. Phase 03B adds Spark-compatible rule adapters, but they are not wired into the T07 Kafka runner. MLlib, MongoDB and HDFS scored-result persistence are not included.

## Official T07 issue

[Issue #47 â€” [T07] Lire le flux avec Spark Streaming](https://github.com/ED-DAMI/FraudGruard/issues/47) is OPEN, assigned to Israe Yaaya, high priority, effort 2/3, and depends on #46.

Requirements: read Kafka with an explicit schema, define a checkpoint, and isolate invalid messages. The repository's uv project requires Python >=3.11, while the streaming package supports Python >=3.8; the Spark driver and workers must use matching Python minor versions. Acceptance: resume after a stop and keep running when a malformed message arrives. The implementation is present, but live Kafka behavior and checkpoint recovery in the approved team runtime remain pending. T06 live Kafka validation is a separate pending check because Mohamed's T04 issue #44 is not complete.

## Runtime and installation

Mohamed confirmed the team configuration below, which matches the tracked `.env.example`. These are version and port settings only; they do not establish that a container or service is currently running.

| Service | Confirmed configuration |
|---|---|
| Hadoop / HDFS | Hadoop 3.4.1; replication 1; NameNode RPC 9000; NameNode UI 9870 |
| Kafka | Kafka 3.9.1; `transactions` topic; 3 partitions; host port 9092 |
| Spark | Spark 3.5.5; NumPy 1.24.4; expected Scala 2.12 connector; master UI 8080; master port 7077; app UI 4040; worker UI 8081; worker allocation 2 cores / 2g |
| MongoDB | MongoDB 7.0; host port 27017 |
| PostgreSQL | PostgreSQL 17; host port 5432 |

Use the exact connector coordinate `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5` from the [Spark 3.5.5 Kafka integration guide](https://spark.apache.org/docs/3.5.5/structured-streaming-kafka-integration.html). Spark 3.5.5 documents Java 8/11/17, Scala 2.12/2.13 and Python 3.8+ support in its [runtime overview](https://spark.apache.org/docs/3.5.5/); PySpark requires matching Python minor versions on driver and workers. The Spark image's actual Java, Python and Scala versions still need inspection. Verify the image's bundled Hadoop client against Hadoop 3.4.1 and NumPy 1.24.4 against the image Python minor before integration. The host's existing PySpark 4.3.0/Java 21 environment is not the target runtime.

Compose-published host ports and Compose-network addresses are different settings. In the current Compose file, a host process uses the configured host binding (Kafka default `localhost:9092`), while a container uses service DNS (Kafka `kafka:29092`, HDFS `namenode:9000`, Spark master `spark-master:7077`, MongoDB `mongodb:27017`, PostgreSQL `postgres:5432`). Keep all application connection settings configurable. See [`ARCHITECTURE.md`](../../docs/streaming/ARCHITECTURE.md) for the configured UI bindings and pre-start port-conflict checklist. No port scan or infrastructure startup was performed for this documentation update.

The Spark Kafka connector is resolved by Spark when the live job starts. No broker address, HDFS path, database credential or production sink is embedded in the T07/T08 modules. The prior exact Spark/Kafka image pulls were blocked; no large image or dependency downloads were retried for this update.

From the repository root, load the D-backed storage helper before syncing dependencies:

```powershell
. ..\FraudGruard-runtime\use-storage.ps1
uv sync --extra streaming --extra test
```

## Local storage configuration

Use project-scoped storage environment variables before syncing or running tests. Keep the venv, uv/pip caches, temporary files, Spark local files, Ivy/Maven caches, local checkpoints, synthetic outputs and PaySim directory on the approved development drive. `FRAUDGUARD_SPARK_LOCAL_DIR` and `FRAUDGUARD_IVY_CACHE` are applied by the Spark session setup. Do not set `HADOOP_HOME` until a trusted compatible Windows Hadoop runtime is available.

## Integration handover

Live Kafka and Spark integration steps are in [`INTEGRATION_RUNBOOK.md`](../../docs/streaming/INTEGRATION_RUNBOOK.md). The runner uses existing services only and requires explicit `--execute-live` before it creates a uniquely named synthetic test topic.

## Architecture and files

- `config.py`: broker/topic, offset, trigger, output, checkpoint and optional event-time anchor validation.
- `session.py`: Spark session with UTC SQL time zone, active Python interpreter for workers, and optional `FRAUDGUARD_SPARK_MASTER` selection.
- `kafka_source.py`: Kafka subscription and transport schema check.
- `schema.py`: explicit `0.2-draft` event, Kafka transport, validation-result and quarantine schemas.
- `validation.py`: strict UTF-8/JSON validation, field allowlist, identity/key checks, exact decimal checks, parsing and route split.
- `routing.py`: separate valid and quarantine streaming queries and checkpoint locations.
- `runner.py`: query startup, wait and graceful stop.
- `rules/`: pure-Python reference rules and Spark 3.5.5-compatible stateless and window adapter plans; not wired into the Kafka runner.
- `cli.py`, `__main__.py`: command-line entry point.
- `tests/`: synthetic-only T07 validation and local Spark tests.

Each route is a separate Kafka query. The valid query and quarantine query therefore read the topic independently and keep checkpoints at `<checkpoint-root>/valid` and `<checkpoint-root>/quarantine`. This doubles source reads and should be reviewed with Mohamed for the deployed topology. Each output may use the development console sink or a separately configured JSON path.

## Run

Run from `big-data/`. Provide broker and durable checkpoint values from the team's approved infrastructure handoff:

```powershell
$env:FRAUDGUARD_KAFKA_BOOTSTRAP_SERVERS = "<value provided by Mohamed>"
uv run --project .. --extra streaming python -m streaming `
  --topic transactions `
  --starting-offsets earliest `
  --trigger-interval "5 seconds" `
  --checkpoint-location "<durable checkpoint root provided by Mohamed>" `
  --valid-output console `
  --quarantine-output console
```

`--bootstrap-servers` can replace the environment variable. `--valid-output` and `--quarantine-output` each accept `console` or `json:<destination path>`. Console output is for development. Do not use production paths until Mohamed confirms them.

To validate synthetic event-time mapping, pass the same hour-boundary anchor used by the producer:

```powershell
  --event-time-anchor 2025-01-01T00:00:00Z
```

The anchor is optional. If supplied, each mapped event must equal `anchor + (step - 1) hours`; the consumer does not invent timestamps. Without an anchor, it validates UTC syntax and mapping identifiers but cannot confirm the producer's chosen anchor.

## Parsing and data quality

Kafka values are bytes and are parsed with the explicit `EVENT_SCHEMA`. Before `from_json`, strict validation checks UTF-8, JSON syntax, duplicate keys, all required keys, all unexpected keys and forbidden keys. This prevents normal Spark projection from silently dropping an invalid or prohibited field.

Accepted event fields are exactly the `0.2-draft` fields documented in [`DATA_CONTRACTS.md`](../../docs/streaming/DATA_CONTRACTS.md). `type` must be `CASH_IN`, `CASH_OUT`, `DEBIT`, `PAYMENT` or `TRANSFER`. `step` and `source_row_number` must be positive JSON integers. The transaction ID must match the producer's fingerprint-plus-row formula. The Kafka key must match `nameOrig`.

The wire `amount` stays a JSON string until validated. T07 provisionally uses Spark `DecimalType(38,18)`: it accepts up to 20 integral digits and 18 effective fractional digits, ignores only excess trailing zeroes, and rejects negative, non-finite, malformed, exponent-form or out-of-range values. It never silently rounds. Confirm this range against the actual source and downstream types before approval.

Every violation is rejected with stable reason codes, including `malformed_json`, `missing_required_field`, `unsupported_contract_version`, `invalid_transaction_id`, `invalid_source_metadata`, `invalid_transaction_type`, `invalid_amount`, `missing_account`, `sender_key_mismatch`, `invalid_producer_timestamp`, `invalid_event_time_mapping`, `prohibited_field` and `unexpected_field`. No warning-only violations are accepted.

## Quarantine and traceability

Quarantine output includes its own `0.2-draft` record version, a deterministic ID from Kafka topic/partition/offset, Kafka topic/partition/offset/timestamp, safely recovered transaction and source contract IDs, a primary `error_code`, bounded reason-code detail, value SHA-256 and byte count, and actual `quarantined_at_utc` processing time. `sanitized_value` is always null. Raw JSON, account keys, labels and balances are not copied into quarantine or logs.

Valid rows retain the event fields plus Kafka topic/partition/offset/timestamp/type/key and `processed_at_utc`. Synthetic `event_time_utc`, producer send time, Kafka timestamp and Spark processing time stay separate.

## Checkpoint and offset behavior

The configured checkpoint root is split into two distinct query locations: `valid/` and `quarantine/`. Use durable paths on the approved deployed filesystem. A restart with an existing checkpoint resumes that query's recorded source offsets; `--starting-offsets` applies only when a query is created with a new checkpoint. If a checkpoint is lost, the configured starting offset may replay data and downstream duplicate handling remains a later task. T07 does not claim end-to-end exactly-once persistence.

Each route is an independent query. If one output query fails, Spark reports the query failure and the runner stops the other route. Verify restart and sink behavior in the approved deployment before accepting the issue.

## Synthetic examples

Valid producer-generated event, with values shown symbolically:

```json
{
  "contract_version": "0.2-draft",
  "id_transaction": "ps1:<sha256-from-fingerprint-and-row>",
  "dataset_fingerprint": "sha256:<source-file-digest>",
  "source_row_number": 1,
  "step": 1,
  "event_time_utc": "2025-01-01T00:00:00Z",
  "event_time_mapping_id": "step-1-at-anchor-v1",
  "event_time_kind": "synthetic_hour_boundary",
  "producer_sent_at_utc": "<actual UTC producer send time>",
  "type": "TRANSFER",
  "amount": "10.25",
  "nameOrig": "C100",
  "nameDest": "C200"
}
```

Synthetic reject example: adding an `isFraud` key makes the event invalid. The quarantine output contains `error_code: "prohibited_field"`, a reason-code detail, Kafka metadata and a payload digest. It does not contain the raw value or the label value.

## Tests

From the repository root, load the D-backed storage helper and use the project virtual environment. The package root is set explicitly for tests that import `streaming.*`.

```powershell
. ..\FraudGruard-runtime\use-storage.ps1
$env:PYTHONPATH = Join-Path (Get-Location) "big-data"
$python = Join-Path $env:UV_PROJECT_ENVIRONMENT "Scripts\python.exe"
& $python -B -m pytest -p no:cacheprovider -q big-data/producer/tests big-data/streaming/tests/test_config.py big-data/streaming/tests/test_validation.py big-data/streaming/tests/test_emptied_account.py big-data/streaming/tests/test_transaction_burst.py big-data/streaming/tests/test_abnormal_amount.py big-data/streaming/tests/test_rule_results.py big-data/streaming/tests/test_burst_window_reference.py big-data/streaming/tests/test_rule_adapter_configuration.py
```

Run the retained Spark rule tests only in the approved Spark 3.5.5 runtime. They have not been executed with the available PySpark 4.3.0 environment:

```powershell
& $python -B -m pytest -p no:cacheprovider -q big-data/streaming/tests/integration/test_t08_spark_3_5_5.py
```

For the T07 CLI and lockfile checks, with the helper loaded:

```powershell
& $python -B -m streaming --help
uv lock --check
```
Latest complete T07 Windows suite before runtime alignment, using PySpark 4.3.0 and Java 21: **87 passed, 2 failed, 0 skipped, 0 errors**, with 2 non-fatal Arrow fallback warnings. This is not evidence for the aligned Spark 3.5.5 runtime. The failures were a Windows Python-worker socket abort during quarantine collection and a checkpoint startup error because HADOOP_HOME and hadoop.home.dir were unset. The Docker registry connection timed out before the 3.5.5 image could be pulled, so a post-alignment full-suite result is pending.

## Known limitations and acceptance status

- [x] Explicit versioned schema and strict validation.
- [x] Separate valid and quarantine routes with configurable query-specific checkpoints.
- [x] Quarantine avoids raw payload and forbidden values.
- [ ] Run the complete suite under the aligned Spark 3.5.5 image; the registry pull is blocked by direct TLS connection timeouts.
- [ ] Prove restart recovery in Mohamed's approved runtime.
- [ ] Prove a malformed Kafka message does not stop the live job.
- [ ] Verify broker source schema, offsets and Kafka connector against T04.
- [ ] Confirm the provisional decimal range and two-query topology with the team.

T08 Phase 03A reference rules and Phase 03B Spark adapters are documented in docs/streaming/T08_RULES.md and implemented under streaming.rules. The adapters are not wired into the T07 Kafka runner or runtime-validated. No production balance input, threshold, or burst configuration is approved. Strict raw-JSON validation uses a Python UDF, so it adds per-message worker overhead; measure this later. T12 is not started.

## Phase 03B T08 rule adapters (in progress, not runtime-validated)

`rules/spark_adapters.py` adds typed, versioned Spark DataFrame adapters for R01/R03 and a distributed R02 window aggregation. R01 defaults to unavailable because no approved pre-transaction balance is in the `0.2-draft` event. R03 defaults to pending with no thresholds. Synthetic-only configurations are explicitly marked and must stay in tests or demonstrations.

R02 accepts only the producer's synthetic hour-boundary event mapping after checking the mapping ID and `event_time_utc = anchor + (step - 1) hours`. Tumbling windows are aligned to the configured step-1 anchor. The Spark query plan uses `withWatermark`, `dropDuplicatesWithinWatermark(id_transaction)`, a sender/window aggregation, and append output. Its result grain is a finalized sender-window aggregate, not a transaction-level decision. Events without an approved mapping use the separate unavailable-result projection. Spark's native aggregate supports the explicit late-event DROP policy; `REPORT_UNAVAILABLE` needs a separate stage and is rejected by the aggregate adapter.

The deduplication state is bounded by the event-time watermark and stored in the query checkpoint. It protects duplicate IDs within that state horizon; it is not permanent replay deduplication after checkpoint loss or a new query. Append output waits for the window to be finalized after the watermark passes its end. PaySim steps remain simulated hours and no sub-hour time is fabricated.

The complete independent selection passed **133 tests** after the Phase 03B validation fixes. The six retained Spark 3.5.5 integration tests were collected but not executed because the available local environment is PySpark 4.3.0, not the target runtime. The team runtime and production R01/R02/R03 configuration remain pending. No T08 acceptance claim is made.

From the repository root in an environment already using Spark 3.5.5:

```powershell
$env:PYTHONPATH = Join-Path (Get-Location) "big-data"
python -m pytest -p no:cacheprovider -q big-data/streaming/tests/integration/test_t08_spark_3_5_5.py
```
