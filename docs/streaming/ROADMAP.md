# Streaming Development Roadmap

**Status:** Phase 02 implementation is preserved on feat/israe-fraud-streaming as work in progress for review. T06 live Kafka integration and deployed checkpoint recovery remain pending.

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
- The feature currently pins provisional PySpark 4.3.0 and connector org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0. Latest upstream origin/main sets the team image to Spark 3.5.5; the official 3.5.5 connector is _2.12:3.5.5. The versions and Scala binary lines do not match, and uv.lock has a merge conflict. Resolve the team runtime contract and regenerate the lock before live use. Local Python 3.11.7 and Java 21.0.2 match the provisional 4.3 environment only.
- Strict validation checks JSON syntax, duplicate keys, exact field allowlist, producer contract version, deterministic ID/fingerprint/row consistency, sender Kafka key, PaySim type, step, UTC fields, configured synthetic mapping, account IDs and exact decimal bounds.
- The amount conversion is `DecimalType(38,18)` and rejects values that require rounding or exceed its precision. This range remains provisional pending source and downstream review.
- Invalid messages are isolated with safe structured reason codes, source topic/partition/offset/timestamp, payload SHA-256 and size. Raw payload values and fraud labels are not copied into quarantine.
- Valid and quarantine routes each have their own checkpoint under the configured root. `startingOffsets` applies only to a new query; a restart reuses the checkpoint. This setup opens two Kafka queries over the topic and should be reviewed with Mohamed.
- Development output supports console or a separately configured JSON destination. No production paths or endpoints are set.

### Verification and pending acceptance

- Latest complete D: run: **87 passed, 2 failed, 0 skipped, 0 errors**, with 2 non-fatal Arrow fallback warnings; producer-only reports **33 passed**. uv lock --check passes on the feature tree.
- Unit validation and producer-to-Spark contract checks pass. In the latest local Spark run, the metadata-routing test failed during quarantine collection after the Python worker connection was aborted by Windows. The retained restart test failed before query startup because HADOOP_HOME and hadoop.home.dir are unset. Its separate checkpoint, restart, progress and output-offset assertions remain intact and unverified.
- Producer snapshots fingerprint, preflight and publish the same bytes, use a dedicated D: temp path when configured, and clean up after copy/publish failures.
- Docker Desktop was started, but its selected desktop-linux API returns HTTP 500 Internal Server Error; containers and images could not be inspected. The actual Docker data VHDX is on D:. Ubuntu WSL is on C: and was not used for installs. No additional Linux/Hadoop installation was made.
- `uv lock --check` passes. `python -m streaming --help` starts without opening a broker connection.

### Acceptance checklist

- [x] Explicit versioned event schema and strict invalid-message isolation implemented.
- [x] Distinct configurable valid/quarantine checkpoints implemented.
- [ ] Complete local Spark validation/routing execution; the latest metadata/quarantine Spark action failed on a Windows Python worker connection abort.
- [ ] Verify job restart from each checkpoint in the approved container/runtime.
- [ ] Verify malformed Kafka messages do not terminate either live query.
- [ ] Verify Kafka source metadata and configured offsets against Mohamed's broker.

## Phase 03 - T08 fraud rules and event-time state (not started)

Official [issue #48](https://github.com/ED-DAMI/FraudGruard/issues/48) is OPEN, assigned to Israe, and depends on #43 (Walid's PaySim exploration) and #47 (Spark ingestion), both OPEN. It requires: emptied-account detection where amount equals the entire pre-transaction balance; a burst rule using a time window and watermark; an abnormal-amount threshold by transaction type; and configurable thresholds. Acceptance requires a boolean from each rule and positive/negative tests for each.

Preparation only; implementation waits for these contracts:

- Walid's #43 report must validate previous-balance meaning/availability, sender burst relevance and justified type-specific thresholds. Previous balances stay out of live events until approved.
- Burst scope is provisionally sender activity because the Kafka key is `nameOrig`; confirm sender-only versus both transaction sides, window width, watermark delay and late-event behavior.
- PaySim `step` is simulated-hour resolution. Any event-time mapping stays synthetic at hour boundaries; do not infer sub-hour arrival order.
- Synthetic unit fixtures can exercise rule interfaces, configurable test values, boolean/explainable outputs, and positive/negative cases. They cannot establish production thresholds or approve a balance feature.
- Define `id_transaction` deduplication and the retention/watermark interaction before burst counts are considered replay-safe. Duplicate source rows with distinct row numbers remain distinct IDs.
- Agree the rule result fields and missing-input semantics with T12/MongoDB/HDFS consumers before publishing them.

## Phase 04 — T12 MLlib integration and scored persistence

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
