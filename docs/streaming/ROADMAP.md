# Streaming Development Roadmap

**Status:** Phase 03A is preserved in the published feature branch; Phase 03B T08 work is in progress and runtime-unverified. T06 live Kafka integration, Spark 3.5.5 execution and deployed checkpoint recovery remain pending.

## Verified baseline and official T06

- Active branch: feat/israe-fraud-streaming, based on 52ca67c10c6a4e7172f3b44b3e5f6f81793687a0.
- Local main remains at the baseline. Fetched origin/main is fb3ac645adf84c8a877a9a77c64c5f9044711f70; the feature branch has not merged it.
- The initial architecture and producer commits remain in local history alongside the producer cleanup fix and T07 work-in-progress commit; the feature branch preserves all four changes.
- Official T06 is GitHub issue #46, OPEN and assigned to Israe Yaaya. It requires JSON publication to transactions, step order with configurable rate, sender-account key, deterministic id_transaction, and no isFraud detection variable.
- T06 acceptance: messages visible in the topic; same source row keeps the same ID on replay.
- Dependency: #44 (Mohamed, T04 Docker Compose) is OPEN and depends on #42 (Walid, T02 repository preparation), also OPEN. Broker visibility is not yet verified.

## Phase 01 — T06 producer

Implemented in big-data/producer:

- Configuration and CLI, including dry-run, broker/topic options, replay speed, optional limit, event-time anchor and flush timeout.
- Streaming CSV reader, exact PaySim header/row validation and a complete chronological preflight.
- SHA-256 source fingerprint and deterministic id_transaction from fingerprint plus 1-based logical source row number.
- Versioned JSON event projection, sender account key and step ordering.
- Replay pacing that can be replaced by a fake waiter in tests.
- Kafka adapter with all acknowledgments, producer idempotence, delivery callbacks, bounded message timeout and final flush.
- Separate delivery metrics and a modular README.
- Synthetic-only tests; no full PaySim download.

The current producer rejects malformed or unsorted sources before creating a publisher. It copies the source byte-for-byte to a temporary snapshot while computing the fingerprint, then performs preflight and publishing reads from that same snapshot. This keeps memory bounded and uses temporary disk space proportional to source size; it does not externally sort. The snapshot is removed when the run exits. Event time is null unless an explicit UTC hour anchor is supplied. The provisional mapping treats the anchor as the boundary for step 1 and marks the field synthetic.

### T06 acceptance checklist

- [x] Construct JSON events for the documented transactions topic.
- [x] Enforce chronological source order and provide configurable replay speed.
- [x] Use nameOrig as the Kafka key.
- [x] Generate a stable ID from exact source fingerprint and source row number.
- [x] Omit isFraud and isFlaggedFraud from event values.
- [x] Verify repeated IDs and duplicate payload rows with synthetic unit tests.
- [ ] Verify messages visible in the actual Kafka topic; pending Mohamed's broker/infrastructure handoff.
- [ ] Complete the live Kafka integration check against the approved environment.

## Phase 02 — T07 Spark Structured Streaming

### Official issue #47

- Title: `[T07] Lire le flux avec Spark Streaming`; status OPEN; assigned to Israe Yaaya; high priority, effort 2/3.
- Requirements: read Kafka with an explicit schema, define a checkpoint and isolate invalid messages.
- Acceptance: the job resumes after a stop and a malformed message does not stop the job.
- Dependency: #46 (T06). T06 remains OPEN and its broker-visible acceptance check depends on Mohamed's #44 T04 infrastructure work, which is also OPEN and depends on #42.

### Verified implementation

- Added modular configuration, Spark session setup, Kafka source, event schema, validation, routing, runner and CLI under `big-data/streaming/`.
- The feature is aligned to PySpark 3.5.5 and the matching connector org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5. The merged upstream Compose builds from apache/spark:3.5.5-python3 and adds NumPy 1.24.4. The image tag does not pin a Python minor. Spark 3.5.5 supports Java 8/11/17 and Python 3.8+; Mohamed's streaming log reports Python 3.8, which conflicts with the project's Python >=3.11 requirement; the driver and worker pair still needs direct verification. The uv.lock conflict was resolved by regenerating from the merged pyproject.toml, retaining base, producer, test and streaming dependencies.
- Strict validation checks JSON syntax, duplicate keys, exact field allowlist, producer contract version, deterministic ID/fingerprint/row consistency, sender Kafka key, PaySim type, step, UTC fields, configured synthetic mapping, account IDs and exact decimal bounds.
- The amount conversion is `DecimalType(38,18)` and rejects values that require rounding or exceed its precision. This range remains provisional pending source and downstream review.
- Invalid messages are isolated with safe structured reason codes, source topic/partition/offset/timestamp, payload SHA-256 and size. Raw payload values and fraud labels are not copied into quarantine.
- Valid and quarantine routes each have their own checkpoint under the configured root. `startingOffsets` applies only to a new query; a restart reuses the checkpoint. This setup opens two Kafka queries over the topic and should be reviewed with Mohamed.
- Development output supports console or a separately configured JSON destination. No production paths or endpoints are set.

### Verification and pending acceptance

- The last complete Windows run before runtime alignment (PySpark 4.3.0/Java 21) was **87 passed, 2 failed, 0 skipped, 0 errors**, with 2 Arrow fallback warnings. This does not validate the aligned runtime. The metadata-routing test had a Windows Python-worker socket abort and the checkpoint test failed before startup due to missing Windows Hadoop configuration. The aligned full suite is blocked until the official images can be pulled.
- The lockfile resolves 25 packages and uv lock --check passes. The D: virtualenv sync failed on a direct package-index timeout for the pandas wheel; it did not install a new dependency set.
- Producer snapshots fingerprint, preflight and publish the same bytes, use a dedicated D: temp path when configured, and clean up after copy/publish failures.
- The current local Docker CLI cannot connect to the Linux engine. Mohamed separately reports that the team Kafka, Spark, HDFS and MongoDB containers are running and that all 11 Spark Kafka connector dependencies resolved. His streaming log reports Python 3.8 and the application stops at module initialization. No test runner result or Python 3.11 rebuild has been received.
- `uv lock --check` passes. `python -m streaming --help` starts without opening a broker connection.

### Acceptance checklist

- [x] Explicit versioned event schema and strict invalid-message isolation implemented.
- [x] Distinct configurable valid/quarantine checkpoints implemented.
- [ ] Complete Spark 3.5.5 validation/routing in the isolated Linux container; image pull is blocked by registry network access.
- [ ] Verify job restart from each checkpoint in the approved container/runtime.
- [ ] Verify malformed Kafka messages do not terminate either live query.
- [ ] Verify Kafka source metadata and configured offsets against Mohamed's broker.

## Phase 03A - T08 independent reference rules (committed; T08 not accepted)

Official [issue #48](https://github.com/ED-DAMI/FraudGruard/issues/48) is OPEN. It requires boolean results and positive/negative tests for emptied-account, burst and per-type abnormal-amount rules. It depends on #43 and #47. Issue #43 is CLOSED, but its body requirements remain unchecked and no exploration report is present in this repository; #47 remains OPEN with runtime validation pending.

Committed pure-Python, synthetic-only reference implementations under big-data/streaming/rules with deterministic versioned results. They do not complete T08 or connect rules to the live Spark queries.

- Previous-balance semantics and inference availability remain unresolved; no balance was added to the Kafka contract. R01 accepts an explicit synthetic pre-transaction balance and returns unavailable when it is missing or invalid.
- R02 uses provisional sender scope and integer PaySim step windows; late-event policy and config are explicit. The reference deduplicates IDs but keeps unbounded state. Spark watermark/state-store behavior and duplicate retention remain unverified.
- PaySim step is simulated-hour resolution. The reference uses whole-step tumbling windows and does not invent sub-hour timestamps.
- R03 threshold fixtures are labelled synthetic-only. There are no production threshold values. The reference tests cover positive/negative boolean decisions and explicit unavailable outcomes.
- Phase 03B adapter code deduplicates transaction IDs before counting with bounded watermark state; replay after checkpoint loss or a new checkpoint may count again.
- Rule results propose rule ID/version, availability, nullable boolean match, reason code and deterministic evidence. Confirm unavailable-result behavior against the issue boolean criterion before production use.


## Phase 03B - T08 Spark adapters and distributed burst state (in progress, unverified)

Phase 03A was preserved as commit `d9b580861c1884fb814d6f592d1a3b4e57290a2f` and pushed normally; local and remote feature heads matched. The Phase 03A independent selection passed 120 tests before Phase 03B; after the Phase 03B validation fixes, the current independent selection passes 133 tests. The Spark 3.5.5 integration tests were collected but not executed.

Issue #43 remains CLOSED with unchecked deliverables. Its comments are empty; the issue timeline contains no linked PR or commit; fetched branches and history contain no exploration report or relevant Walid commit. Production balance semantics and thresholds remain gated.

Spark adapters implement exact Decimal R01/R03 expressions and a synthetic/approved configuration status gate. R02 is designed as watermark + bounded `dropDuplicatesWithinWatermark(id_transaction)` + sender-tumbling-window count in Append mode. The output is a finalized window aggregate with deterministic `window_id`, not a transaction-level decision. Unmapped transaction rows are separate unavailable results. DROP is the only supported Spark late policy in this implementation; per-record late-unavailable reporting needs a separate stage. Spark ID-only dedup suppresses repeats but does not detect conflicting sender/step payloads; this relies on the producer identity contract.

Spark 3.5.5 integration tests are retained for local DataFrame behavior, reference agreement, duplicate handling, event-time boundaries, multiple micro-batches, watermark cleanup and same-checkpoint restart. They have not run. The installed local environment is PySpark 4.3.0; no large downloads were retried. This work is not T08 acceptance and is not connected to the T07 Kafka runner. No R01 balance, R03 production threshold or R02 production window/count/watermark configuration is approved.

## Confirmed team runtime configuration (not runtime-verified)

Mohamed confirmed Hadoop 3.4.1, Kafka 3.9.1, Spark 3.5.5, NumPy 1.24.4, MongoDB 7.0, PostgreSQL 17, Kafka topic `transactions` with three partitions, HDFS replication 1, the published host ports, and Spark worker allocation of two cores/2g. These values match the tracked `.env.example`; no `.env` was created or modified.

Compose-internal addresses observed in the repository are Kafka `kafka:29092`, HDFS `namenode:9000`, Spark `spark-master:7077`, MongoDB `mongodb:27017`, and PostgreSQL `postgres:5432`. Host bindings are separate and remain configurable. No services were started and no service health or port availability was inferred from configuration. Before future startup, inspect every published port conflict, including the DataNode ports declared by Compose.

The Spark 3.5.5/Scala 2.12 Kafka connector remains `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5`. Mohamed's streaming log reports Python 3.8; this conflicts with the project's >=3.11 requirement. The driver/worker Python pair, Java and Scala versions, NumPy compatibility, and Spark Hadoop-client compatibility with HDFS 3.4.1 remain to be verified. The two-core/2g Spark allocation and three Kafka partitions bound the T08 test environment; watermark-bounded state and synthetic-load measurements are required before production tuning. HDFS replication 1 means one configured copy and no replica redundancy.

## Phase 04 - T12 MLlib integration and scored persistence

- Walid supplies a versioned Spark MLlib artifact, ordered feature manifest, preprocessing, label mapping and score semantics.
- Validate forbidden-field exclusions before streaming inference.
- Integrate model output as score_risque without describing it as a calibrated probability unless calibration is documented.
- Add the approved alert combination policy, MongoDB idempotent upsert and HDFS scored-row output.
- Align warehouse field mapping with Asmae without modifying her components.

## Phase 05 — Recovery and performance

- Verify producer replay after restart and duplicate payload identity behavior.
- Verify MongoDB upserts and HDFS batch staging/commit behavior under retry.
- Test checkpoint reuse, checkpoint loss and intentional new-run behavior.
- Report accepted/rejected counts, delivery failures, pending records, throughput and wall-clock latency.
- Separate producer-send-to-score and producer-send-to-sink-commit from synthetic event time.
- Do not claim end-to-end exactly-once behavior without evidence at every persistence boundary.


## Phase 04A - T12 scoring foundations (published WIP)

Issue #52 is OPEN and depends on #48 and #50. Standard-library contracts and synthetic tests cover model manifests, feature allowlists, positive-class score extraction, rule status normalization, explicit score availability, a pluggable scoring-policy interface, deterministic transaction/window identities, explainable records, and draft persistence schemas. No production model or score formula exists in the inspected repository. Phase 04A is published as WIP; T12 is not complete.

The latest full independent producer/streaming/runner suite passed **210 tests and failed 1**, with **0 skipped, 0 errors, and 2 Arrow fallback warnings**. The retained local checkpoint restart test still fails on Windows before query startup because Hadoop reports `HADOOP_HOME and hadoop.home.dir are unset`. Six Spark 3.5.5 integration tests were collected but not executed. The focused runner-helper plus persistence suite passed **36 tests**. `uv lock --check` and the streaming CLI `--help` startup passed. These results are not T07 or T12 runtime acceptance.

## Phase 04B - T12 persistence foundations (uncommitted review work)

Added a dependency-free Mongo alert document/upsert protocol, a local filesystem test double for versioned staged scored-row batches and commit-marker recovery, and explicit UTC latency calculations. Synthetic tests cover duplicate/retried writes, interrupted staging, decimal strings, missing scores and deterministic identities. No live MongoDB/HDFS client or write path is implemented. See [T12_PERSISTENCE.md](T12_PERSISTENCE.md).

The proposed HDFS protocol assumes one writer per query/run/batch and same-filesystem atomic publication; HDFS 3.4.1 semantics remain unverified. The local committed-row scan is a correctness prototype, not a scalable index. Cross-sink Mongo/HDFS atomicity is not claimed. T12 remains OPEN; production model/configuration artifacts, sink interfaces, restart tests and latency instrumentation in the aligned runtime remain pending.
