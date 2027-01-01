# Streaming Development Roadmap

**Status:** updated during Phase 01. T06 producer is implemented on the feature branch; Kafka-topic integration remains pending.

## Verified baseline and official T06

- Active branch: feat/israe-fraud-streaming, based on 52ca67c10c6a4e7172f3b44b3e5f6f81793687a0.
- origin/main remained at that baseline after fetch. main was not modified.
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

## Phase 02 — T07 Spark parsing and validation

- Read Kafka transport columns and parse the 0.2-draft business event schema explicitly.
- Validate required values and supported contract versions.
- Isolate malformed/unsupported events in the sanitized quarantine contract.
- Use durable query-specific checkpoints after Mohamed confirms storage behavior.
- Test checkpoint resume and invalid-message routing with the Kafka integration environment.

## Phase 03 — T08 fraud rules and event-time state

- Keep each rule modular and configurable.
- Implement emptied-account logic only after previous-balance meaning and availability are validated.
- Confirm whether the burst rule counts outgoing sender activity or both transaction sides.
- Confirm window, watermark and late-event behavior against the synthetic hourly event-time convention.
- Obtain per-type threshold evidence from Walid; no values are set here.
- Evaluate rules against offline labels only after decisions are emitted.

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
