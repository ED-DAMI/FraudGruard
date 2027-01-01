# FraudGuard Spark Streaming Consumer

T07 consumer for Kafka topic `transactions`. It parses the producer's `0.2-draft` event, validates the original JSON before Spark can discard unknown fields, and routes accepted rows separately from sanitized rejects. It does not implement fraud rules, windows, MLlib inference, MongoDB or HDFS scored-result persistence.

## Official T07 issue

[Issue #47 â€” [T07] Lire le flux avec Spark Streaming](https://github.com/ED-DAMI/FraudGruard/issues/47) is OPEN, assigned to Israe Yaaya, high priority, effort 2/3, and depends on #46.

Requirements: read Kafka with an explicit schema, define a checkpoint, and isolate invalid messages. Acceptance: resume after a stop and keep running when a malformed message arrives. The implementation is present, but live Kafka behavior and checkpoint recovery in the approved team runtime remain pending. T06 live Kafka validation is a separate pending check because Mohamed's T04 issue #44 is not complete.

## Runtime and installation

The optional streaming extra currently pins a provisional local PySpark 4.3.0 build and connector org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0. Latest upstream origin/main configures the team image as Spark 3.5.5, whose documented connector is _2.12:3.5.5; these runtimes are incompatible. The feature dependency and upstream uv.lock also conflict, so dependency alignment and lock regeneration need review before live use. Local Python 3.11.7 and Java 21.0.2 fit the provisional Spark 4.3.0 runtime, but do not establish team compatibility. See [Spark 3.5.5](https://spark.apache.org/docs/3.5.5/) and its [Kafka connector guide](https://spark.apache.org/docs/3.5.5/structured-streaming-kafka-integration.html).

From the repository root:

```powershell
uv sync --extra streaming --extra test
```

The Kafka connector JAR is resolved by Spark from Maven when the live job starts. No Kafka or Hadoop endpoint is set in this project.

## Local storage configuration

Use project-scoped storage environment variables before syncing or running tests. Keep the venv, uv/pip caches, temporary files, Spark local files, Ivy/Maven caches, local checkpoints, synthetic outputs and PaySim directory on the approved development drive. `FRAUDGUARD_SPARK_LOCAL_DIR` and `FRAUDGUARD_IVY_CACHE` are applied by the Spark session setup. Do not set `HADOOP_HOME` until a trusted compatible Windows Hadoop runtime is available.

## Architecture and files

- `config.py`: broker/topic, offset, trigger, output, checkpoint and optional event-time anchor validation.
- `session.py`: Spark session with UTC SQL time zone and the active Python interpreter for workers.
- `kafka_source.py`: Kafka subscription and transport schema check.
- `schema.py`: explicit `0.2-draft` event, Kafka transport, validation-result and quarantine schemas.
- `validation.py`: strict UTF-8/JSON validation, field allowlist, identity/key checks, exact decimal checks, parsing and route split.
- `routing.py`: separate valid and quarantine streaming queries and checkpoint locations.
- `runner.py`: query startup, wait and graceful stop.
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

From the repository root:

```powershell
uv run --extra streaming --extra test python -m pytest -p no:cacheprovider -q big-data/producer/tests big-data/streaming/tests
uv run --extra streaming python -m streaming --help
uv lock --check
```

Latest complete D: run: **87 passed, 2 failed, 0 skipped, 0 errors**, with 2 non-fatal Arrow fallback warnings. The metadata-routing Spark test reached valid output but its quarantine collect intermittently failed when the Python worker connection was aborted by Windows. The retained rate-source restart test separately fails before query startup because this host has neither HADOOP_HOME nor hadoop.home.dir. Both tests and assertions remain intact. These failures leave local Spark worker and checkpoint behavior unverified; no Kafka source was used.

## Known limitations and acceptance status

- [x] Explicit versioned schema and strict validation.
- [x] Separate valid and quarantine routes with configurable query-specific checkpoints.
- [x] Quarantine avoids raw payload and forbidden values.
- [ ] Complete Spark validation/routing execution against synthetic T06-built events; latest Windows run failed during quarantine collection with a Python worker connection abort.
- [ ] Prove restart recovery in Mohamed's approved runtime.
- [ ] Prove a malformed Kafka message does not stop the live job.
- [ ] Verify broker source schema, offsets and Kafka connector against T04.
- [ ] Confirm the provisional decimal range and two-query topology with the team.

Strict raw-JSON validation currently uses a Python UDF, so it adds per-message Python-worker overhead; measure this in the later performance task. No T08 rules/windows or T12 MLlib/scoring/persistence are included. No real Kafka integration or full PaySim dataset was used.
