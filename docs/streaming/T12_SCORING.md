# T12 scoring and persistence drafts

**Status:** Phase 04A scoring foundations are published as work in progress. Phase 04B persistence and metrics foundations are published as WIP. T12 issue #52 remains OPEN. This document does not claim T08, T10, T11, or T12 acceptance.

## Verified task and dependencies

Official issue #52, [T12 Scorer le flux et écrire les résultats](https://github.com/ED-DAMI/FraudGruard/issues/52), requires calculating score_risque, writing alerts to MongoDB, writing transactions/results to HDFS, avoiding duplicates with id_transaction, and measuring latency. Acceptance asks for an alert from a suspicious transaction and no duplicate after restart. It specifies no formula, model feature list, weights, score cutoff, or calibrated probability.

T12 depends on #48 (T08 rules) and #50 (Walid's T10 MLlib model). Both remain OPEN. #50 depends on #49 (T09 feature preparation), also OPEN; #51 evaluation is OPEN. Issue #43 is CLOSED, but its checklist is unchecked and no exploration report, model pipeline, or model artifact was found in the available branch trees and repository. Walid's Python/MLlib runtime is unknown.

Mohamed's logs report a running Spark 3.5.5 team service and successful Kafka connector resolution, but its streaming interpreter is Python 3.8. The repository and lockfile require Python >=3.11. Runtime alignment and actual distributed test results remain pending.

## Versioned model manifest

The Python contract uses manifest version 1.0-draft and statuses pending, synthetic_test_only, and approved. It records:

- Model ID/version, artifact URI/format/SHA-256, Spark version.
- Feature schema version and ordered feature definitions (name, type, nullability, decision timing, approval reference).
- Fitted preprocessing stage order and missing-value policy.
- Label-to-index mapping and positive class index.
- Prediction column, score column, scalar/vector output shape, and declared score semantics.
- Calibration method when and only when semantics are calibrated_probability.
- Training and test time periods, evaluation reference, and approval reference.

Pending manifests carry no assumed artifact or features. An approved manifest is rejected unless its artifact, Spark 3.5.5 target, feature contract, preprocessing, missing-value policy, label mapping, positive class, score semantics and temporal evaluation provenance are complete. Every approved feature must have evidence that it is available before the transaction. Exact output column and model feature definitions remain Walid-owned.

## Inference and score behavior

Inference inputs use an exact manifest allowlist. Labels, source fraud flags, post-transaction balances, undeclared fields, wrong types and non-finite decimals are rejected. A feature with pending timing, including unvalidated previous balances, yields pending availability. Missing required inputs yield unavailable; neither state is converted to a negative fraud decision.

Score extraction uses only the manifest's declared column and shape. A class vector uses the declared positive-class index. Missing score output is unavailable, and incomplete score semantics remain pending. No probability column is assumed. A model score remains its declared raw score, raw margin, uncalibrated probability, or calibrated probability; calibrated semantics require explicit calibration provenance.

Rule results normalize to evaluated, unavailable, or pending. Only evaluated results have a boolean match. Unavailable and pending results keep matched=null.

## Risk policy and deterministic identities

Issue #52 has no scoring formula. The API accepts a versioned policy and a separately supplied strategy. No production strategy, weight, threshold, or feature is defined here. The built-in policy status defaults to pending; synthetic policies execute only when a caller explicitly enables synthetic use. A strategy receives the model score and tri-state rule results and must return score semantics, alert status, reason code and evidence. A missing strategy or pending policy yields a pending score/alert.

Transaction decision identity is td1: plus SHA-256 over id_transaction, manifest fingerprint, policy fingerprint, rule-configuration fingerprint, and rule IDs/versions. Processing run ID and wall-clock times are excluded, so retrying the same transaction under the same versions keeps the identity. Changing a manifest, policy, or rule configuration changes the identity.

Transaction decision records support transaction-level results such as R01/R03. Finalized R02 outputs are sender-window aggregates and are rejected from transaction records. The separate wa1 sender-window identity includes sender, window boundaries, rule/version, and configuration fingerprint. No finalized window result is retrospectively applied to each earlier transaction.

## Draft persistence contracts

All schemas below are proposals and perform no writes.

### MongoDB transaction alerts

Proposed collection: fraud_alerts (name pending Mohamed/team confirmation). One current transaction alert document per id_transaction:

    _id: id_transaction
    id_transaction
    decision_id
    record_version
    selected safe transaction metadata
    model_id, model_version, manifest_fingerprint
    score_risque, score_status, score_semantics
    rule_results: [{rule_id, rule_version, status, matched, reason_code, evidence}]
    alert_status, explanation, policy/configuration fingerprints
    event_time_utc, received_at_utc, scored_at_utc, persisted_at_utc
    processing_run_id, source_topic, source_partition, source_offset

Proposed uniqueness is _id=id_transaction with an idempotent replace/upsert by id_transaction. A changed approved policy would replace the current alert; scored HDFS history would preserve versioned decisions. Team confirmation is needed on this retention rule and whether an alert document is written only for alert_status=alert. Pending/unavailable scores must never become no_alert.

### Sender-window behavioral alerts

Proposed separate collection: sender_window_alerts. The _id is window_alert_id; record grain is sender plus finalized event-time window. Store sender, window boundaries, count, R02 rule/version, config fingerprint, evaluated/unavailable/pending status, nullable match, evidence, processing run and processing time. Do not include a fabricated id_transaction.

### HDFS scored results

Proposed Parquet dataset grain: one transaction decision per id_transaction and model/policy/rule configuration, including decision_id, safe source fields, model/rule results, score semantics, alert status, evidence, config fingerprints and processing timestamps. Sender-window R02 aggregates use a separate dataset/grain keyed by window_alert_id.

A checkpoint or append-only Parquet write does not guarantee idempotency. Proposed recovery is deterministic staging per query/batch, validate staged rows and source-offset uniqueness, then publish through a committed manifest/atomic same-filesystem rename where Mohamed confirms HDFS semantics. Retries must detect an existing decision_id and avoid appending a second logical result. Checkpoint loss/new-query replay still requires key-based compaction or upsert semantics. This remains a design proposal until tested against HDFS 3.4.1.

### Metrics and partial sink failure

Proposed metrics include run/query/batch IDs, source topic/partition/offset, accepted/rejected counts, model/rule/policy versions, received/scored/Mongo-ack/HDFS-commit UTC times, stage latency, delivery errors and pending/unacknowledged counts. Synthetic event time is stored separately and is not a processing-latency clock. Prefer monotonic durations within one process; cross-process producer-to-sink latency needs clock-synchronization evidence.

MongoDB and HDFS do not form one atomic transaction. Each sink needs its own idempotency boundary; retrying a partially successful batch must safely repeat the successful sink operation and complete the failed one. A reconciliation record/metric is required. The independent local/mock persistence and metrics foundations are described in [T12_PERSISTENCE.md](T12_PERSISTENCE.md); they do not perform live MongoDB/HDFS writes.

The official issue #52 acceptance criteria remain open: calculate `score_risque`, write MongoDB alerts, write transactions/results to HDFS, avoid duplicates using `id_transaction`, measure latency, emit an alert for a suspicious transaction, and avoid duplicate alerts after restart. The foundation does not supply a production scoring formula or live service evidence.

## Outstanding owners and decisions

- Walid: #49 feature list/types/timing, shared batch/stream preprocessing, missing-value plan; #50 fitted MLlib pipeline and label mapping, positive class, output column/score semantics, artifact checksum and temporal split; #51 comparison metrics and evaluation provenance.
- Mohamed: Python 3.11 alignment for driver and workers, actual Java/Scala verification, durable HDFS checkpoint/write/rename semantics, test service access and allowed Mongo collection.
- Asmae: scored-row and alert mapping to the warehouse; no warehouse component was changed.
- Israe/team: approve a score-combination strategy, alert cutoff, unavailable-result policy and history/overwrite behavior before production.
