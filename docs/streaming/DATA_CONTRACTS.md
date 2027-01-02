# Streaming Data Contracts

**Status:** versioned draft contracts. Current draft identifier: 0.2-draft. No downstream consumer has approved these interfaces yet.

## Revision note

The Phase 00.5 draft used transaction_id. Official GitHub issue #46 asks for id_transaction, and the README warehouse also names id_transaction. The Kafka wire field and all producer-facing contracts now use id_transaction. This is an explicit breaking draft revision from 0.1-draft to 0.2-draft, not a silent alias. Python modules and downstream integrations must use this spelling or add an explicitly reviewed mapping.

## Common conventions

- Kafka values use UTF-8 JSON. Consumers must use explicit schemas; schema inference is not part of this contract.
- All event objects carry contract_version set to 0.2-draft. Unsupported versions are rejected or quarantined, never silently coerced.
- Timestamps are RFC 3339 UTC strings ending in Z. Synthetic event time and actual wall-clock timestamps are distinct fields.
- Monetary values are JSON strings. T07 provisionally accepts exact values representable as Spark `DecimalType(38,18)` (at most 20 integral digits and 18 effective fractional digits) and rejects inputs that would need rounding. Confirm this range against the approved source and downstream storage before treating it as final.
- id_transaction is stable for a source file and logical CSV data row.
- isFraud is absent from all inference events, inference requests/responses, alerts and scored HDFS rows. It may exist only in an isolated offline label source if T01 is approved.
- isFlaggedFraud is excluded from the initial inference contract.
- newbalanceOrig and newbalanceDest are excluded from the initial pre-transaction design.
- oldbalanceOrg and oldbalanceDest are pending fields. They are not present in the v0.2 Kafka event until their semantics and decision-time availability are validated.

## 1. Kafka transaction event — 0.2-draft

**Purpose:** one PaySim source row represented as an inference-safe transaction event.

### Fields in the current draft

| Field | Draft type | Requirement and meaning |
|---|---|---|
| contract_version | string | Required; 0.2-draft. |
| id_transaction | string | Required; deterministic ID from the exact source fingerprint and source row number. |
| dataset_fingerprint | string | Required; sha256:<hex digest> over exact source file bytes. |
| source_row_number | integer | Required; 1-based logical data-row ordinal after the CSV header, captured before replay. |
| step | integer | Required; original PaySim simulated-hour coordinate. |
| event_time_utc | string or null | Null unless an event-time anchor is configured. If set, it is a synthetic hour boundary, not an observed timestamp. |
| event_time_mapping_id | string or null | step-1-at-anchor-v1 when event_time_utc is set. |
| event_time_kind | string or null | synthetic_hour_boundary when event_time_utc is set. |
| producer_sent_at_utc | string | Required; actual producer wall-clock time, separate from event_time_utc. |
| type | string | Required; original transaction type. |
| amount | decimal string | Required; original amount. |
| nameOrig | string | Required sender account identifier and proposed Kafka key. |
| nameDest | string | Required destination account identifier. |

T07 accepts the documented PaySim transaction names `CASH_IN`, `CASH_OUT`, `DEBIT`, `PAYMENT` and `TRANSFER`. The rule is input-domain validation only; it does not define fraud features or decisions.

### Pending and excluded fields

- oldbalanceOrg and oldbalanceDest are pending and omitted until availability is validated.
- isFraud and isFlaggedFraud are prohibited from the event.
- newbalanceOrig and newbalanceDest are prohibited from the initial pre-transaction event.
- The producer validates the source CSV header against the complete expected PaySim source header, then projects only the approved event fields.

### Identity and ordering

Compute the SHA-256 of the exact source file as dataset_fingerprint. Compute id_transaction from the UTF-8 canonical string:

    fraudguard-paysim-v1
    <dataset_fingerprint>
    <source_row_number>

Prefix the resulting digest with ps1:. Exact duplicate payload rows at different source row numbers therefore keep distinct identities; replay of the same exact file reproduces the same identities.

The required replay order is (step, source_row_number). The source row ordinal is captured before replay and is the stable tie-breaker. The current producer copies the source into a temporary snapshot while hashing it, then preflights and publishes from that same snapshot. It rejects a decrease in step before creating a publisher and does not externally sort.

### Synthetic event-time mapping

When an anchor is configured, it must be UTC and aligned to an hour boundary. The proposed mapping defines the anchor as the synthetic boundary for step 1:

    event_time(step) = anchor_utc + (step - 1) hours

The mapping identifier is step-1-at-anchor-v1. No sub-hour offsets are added. Without an anchor, event_time_utc, event_time_mapping_id and event_time_kind are null. Replay speed changes wall-clock pacing only and never changes step or event_time_utc.

## 2. Invalid-message quarantine record — 0.2-draft

| Field | Draft type | Meaning |
|---|---|---|
| contract_version | string | 0.2-draft. |
| quarantine_id | string | Deterministic from Kafka topic, partition and offset where available. |
| source_topic | string | Kafka topic supplied by the runtime. |
| source_partition | integer or null | Kafka partition, when available. |
| source_offset | integer or null | Kafka offset, when available. |
| kafka_record_timestamp_utc | string or null | Kafka timestamp, not PaySim event time. |
| id_transaction | string or null | Present only if it matches the transaction ID format. |
| source_contract_version | string or null | Event contract version, if safely recovered. |
| error_code | string | First stable rejection reason, such as malformed_json, missing_required_field, invalid_amount, prohibited_field or unsupported_contract_version. |
| error_detail | string | Bounded list of structured reason codes; contains no raw payload or label values. |
| raw_value_sha256 | string | Digest of the original Kafka value for correlation. |
| raw_value_bytes | integer | Original Kafka value length. |
| sanitized_value | string or null | T07 writes null and retains no raw payload. |
| diagnostic_context | string | Safe byte-count context only; the T07 implementation does not copy raw values into quarantine. |
| quarantined_at_utc | string | Actual processing wall-clock time. |

`contract_version` versions the quarantine record itself. `source_contract_version` records the incoming event version when it can be recovered. `quarantine_id` is `q1:` plus a SHA-256 digest of topic, partition and offset. The quarantine is not a label store. Raw payloads are not retained.

## 2a. T07 validated Spark projection

The Kafka source keeps key, value, topic, partition, offset, timestamp and timestampType transport fields. T07 parses the value with an explicit event schema and only exposes a valid row when strict raw-JSON validation and typed parsing both succeed. The valid projection retains all draft event fields and adds `kafka_topic`, `kafka_partition`, `kafka_offset`, `kafka_record_timestamp_utc`, `kafka_timestamp_type`, `kafka_key` and `processed_at_utc`. `amount` is cast to `DecimalType(38,18)` only after proving that no non-zero digits would be rounded.

Malformed JSON, duplicate JSON keys, missing fields, wrong JSON types, unsupported versions, invalid deterministic IDs or source metadata, unsupported transaction types, invalid amounts, missing accounts, sender-key mismatch, invalid timestamps, event-time mapping mismatch, forbidden fields and unexpected fields are rejected. The parser checks field names before `from_json`, so Spark projection cannot silently drop an unknown or forbidden field. No rejected value enters the validated inference stream.

The configured event-time anchor is optional. If supplied, every event must carry the exact synthetic mapping expected from that anchor and `step`. If absent, T07 still validates UTC syntax and mapping identifiers for populated synthetic-time fields, but it cannot independently verify the chosen anchor. Processing time, producer send time, Kafka timestamp and synthetic event time remain separate.

## 3. MLlib inference request and response — 0.2-draft

### Request

| Field | Draft type | Meaning |
|---|---|---|
| contract_version | string | 0.2-draft. |
| id_transaction | string | Stable event identity. |
| inference_run_id | string | Persisted identity for one model/rule configuration and replay; stable across restart. |
| model_contract_id | string | Walid-provided model and preprocessing contract. |
| feature_schema_id | string | Walid-provided ordered feature schema/version. |
| features | object/vector | Exact ordered features defined by that schema; no feature list is invented here. |

### Response

| Field | Draft type | Meaning |
|---|---|---|
| contract_version | string | 0.2-draft. |
| id_transaction | string | Must match the request. |
| inference_run_id | string | Must match the request. |
| model_version | string | Immutable artifact version supplied by Walid. |
| feature_schema_id | string | Schema used to build the vector. |
| score_risque | decimal | Model output. Range and transformation are model-contract decisions. |
| score_semantics | string | States whether this is an uncalibrated score, ranking score or calibrated probability. |
| scored_at_utc | string | Actual inference wall-clock time. |

isFraud, isFlaggedFraud and post-transaction balances are forbidden in the feature vector. Probability wording is prohibited unless Walid documents and validates calibration. A missing/incompatible model produces an explicit scoring failure state, never a fabricated numeric score.

## 4. MongoDB consolidated fraud alert — 0.2-draft

**Grain proposal:** one consolidated decision document per id_transaction per inference run, written only when an approved alert policy says it is an alert.

| Field | Draft type | Meaning |
|---|---|---|
| _id | string | Deterministic digest of id_transaction and inference_run_id. |
| contract_version | string | 0.2-draft. |
| id_transaction | string | Stable source identity. |
| inference_run_id | string | Stable across restart. |
| step | integer | Original simulated-hour coordinate. |
| event_time_utc | string or null | Synthetic mapped time only. |
| event_time_mapping_id | string or null | Mapping identifier when event time is set. |
| triggered_rule_ids | array of strings | Versioned rule identifiers; no thresholds are specified here. |
| rule_results | object | Per-rule evaluated/not-evaluated result and rule version. |
| score_risque | decimal or null | Model score, if inference succeeded. |
| score_semantics | string or null | Same semantics as the MLlib response. |
| model_version | string or null | Model artifact version. |
| alert_policy_version | string | Approved combination policy version; pending team definition. |
| created_at_utc / updated_at_utc | string | Actual persistence timestamps. |

Use an idempotent upsert on _id. Whether a later scoring run replaces or retains earlier documents is unresolved; inference_run_id distinguishes independent runs.

## 5. HDFS scored transaction row — 0.2-draft

**Grain proposal:** one row per (id_transaction, inference_run_id), for successfully parsed and scored transactions, not only alerts.

Fields: contract_version, id_transaction, dataset_fingerprint, source_row_number, inference_run_id, step, optional synthetic event_time_utc and event_time_mapping_id, type, amount, nameOrig, nameDest, rule results and versions, optional score_risque, score_semantics, model_version, scored_at_utc and output write time. No labels, fraud flags, previous-balance candidates or post-transaction balances are present in the v0.2 initial design.

### HDFS recovery proposal and limitations

A Spark source checkpoint identifies resumed Kafka offsets but does not alone make arbitrary HDFS side effects idempotent. Append-only Parquet likewise has no unique-key constraint. The proposed writer assigns a stable query/run/batch identity, writes to a staging path, and publishes only after success using a commit marker or an atomic final-path operation supported by the chosen HDFS setup. A retry skips a batch already marked committed. Consumers deduplicate on (id_transaction, inference_run_id).

This protects a retried batch within the same persisted run. It does not provide a native HDFS upsert or automatically remove duplicates from a new run, lost checkpoint or failure outside the commit protocol. Replay/compaction policy and HDFS filesystem semantics remain unresolved with Mohamed and Asmae.

## 6. Pipeline metrics and latency — 0.2-draft

| Field | Draft type | Meaning |
|---|---|---|
| contract_version | string | 0.2-draft. |
| metric_name | string | Stable metric identifier. |
| metric_kind | string | Counter, gauge or histogram observation. |
| value | number | Metric value. |
| unit | string | Explicit unit, such as records, bytes or milliseconds. |
| stage | string | Producer, Kafka, parse, rules, model, MongoDB or HDFS stage. |
| inference_run_id | string or null | Run identity, when applicable. |
| observed_at_utc | string | Actual wall-clock measurement time. |
| id_transaction | string or null | Optional correlation key; avoid high-cardinality aggregate labels. |

Measure accepted/rejected counts, duplicate detections, sink retries/failures, processing throughput and latency distributions. Producer-send-to-score and producer-send-to-sink-commit are proposed wall-clock measures. Do not compute real transaction latency from the synthetic PaySim step. No performance target is set in this draft.

## 7. T08 rule outputs — t08-rules-0.1-draft

This draft is separate from the Kafka transaction event `0.2-draft`. It does not add balances, rule results, or thresholds to Kafka messages. The Spark adapters only append rule columns to the validated T07 projection, or emit a separate R02 window result.

### Transaction-grain R01/R03 result columns

| Field | Draft type | Meaning |
|---|---|---|
| r01/r03_contract_version | string | `t08-rules-0.1-draft`. |
| r01/r03_rule_id | string | Stable identifier `R01` or `R03`. |
| r01/r03_rule_version | string | Rule implementation version, currently `0.1.0`. |
| r01/r03_configuration_version | string | Immutable ID for the exact rule configuration. |
| r01/r03_configuration_status | string | `pending`, `synthetic_test_only`, or `approved`. |
| r01/r03_available | boolean | Whether required approved or synthetic-test inputs were available. |
| r01/r03_matched | boolean or null | Boolean when evaluated; null when unavailable. |
| r01/r03_reason_code | string | Stable explanation for a match, non-match, or unavailable result. |
| r01/r03_evidence | struct | Typed evidence. Monetary values remain Spark Decimal values. |

R01 evidence carries amount and pre-transaction balance only when a separately configured balance input is enabled. The default status is `pending`, so R01 returns unavailable. A production balance input requires an explicit approval reference; synthetic fixtures use `synthetic_test_only`. Labels, post-transaction balances and unapproved prior-balance fields are rejected as rule inputs.

R03 configuration defaults to `pending` and cannot contain thresholds in that state. An approved configuration requires a reference. Synthetic thresholds are permitted only with `synthetic_test_only`. A type without a configured threshold returns unavailable; there is no fallback.

### R02 result grain and event-time semantics

R02 uses a separate result relation. A finalized sender-window row has `contract_version`, rule ID/version, configuration version/status, `result_grain=sender_window`, deterministic `window_id`, `sender_account`, `event_time_mapping_id`, `event_time_anchor_utc`, `window_start_utc`, `window_end_utc`, `unique_transaction_count`, availability, boolean match, reason, structured evidence and processing timestamp. `id_transaction`, `step` and transaction `event_time_utc` are null for this window-grain row; the mapping ID and configured anchor are retained. The window ID is SHA-256 over rule ID/version, configuration version, sender, and window start/end epoch seconds.

The separate transaction-grain unavailable row uses `result_grain=transaction_unavailable`, preserves `id_transaction`, sender, step and input synthetic event time, leaves window/count fields null, and sets `available=false`, `matched=null`. This handles an absent/mismatched synthetic mapping or an unapproved R02 configuration without calling the transaction safe.

The event-time mapping is `anchor_utc + (step - 1) hours`; anchor must be UTC and hour-aligned. Tumbling windows are half-open and aligned so step 1 is the first window boundary. Spark append mode emits a window result only after the watermark passes that window's end. This is a finalized window aggregate, not an earlier per-transaction decision; the output is intentionally delayed and idle event time may delay finalization.

The Spark implementation uses event-time watermarking, `dropDuplicatesWithinWatermark(id_transaction)`, then a window aggregation. Append mode is selected because rows are emitted only once after finalization. The streaming guide disallows chaining stateful operators in Update/Complete mode and disallows an arbitrary `mapGroupsWithState` stage followed by another stateful stage in Append mode; this design uses built-in deduplication and aggregation. The same checkpoint must retain its state schema across restart. Duplicate protection is bounded to the watermark state horizon and does not guarantee permanent deduplication after checkpoint loss or a new query. Spark may or may not process records older than the watermark; this draft selects DROP and does not promise a per-record late rejection output. A `REPORT_UNAVAILABLE` late policy needs a separate stateful stage and remains unresolved.

No T12 model, alert, MongoDB, or HDFS persistence is implemented by this contract. Joining sender-window results to transaction-level scoring remains a downstream design decision.

The Spark deduplicator uses the ID key and does not compare duplicate payloads for conflicting sender/step data. Its correctness assumption is that a repeated producer ID reproduces the same source row fields. A conflict audit is not part of this draft.

## 8. Confirmed runtime and Kafka ordering assumptions

Mohamed confirmed that the configured `transactions` topic has three partitions and that `nameOrig` remains the sender-based Kafka key. Under a fixed topic partition count and stable keyed partitioner, records with the same sender key route to one partition. Kafka guarantees offset order within a partition, not a global order across all three partitions. The producer submits source events in `(step, source_row_number)` order; consumers must not treat cross-partition arrival as global chronological order. Changing the partition count can remap sender keys.

Spark 3.5.5 uses the matching Scala 2.12 connector coordinate `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5`. Team version targets are Hadoop 3.4.1, Kafka 3.9.1, Spark 3.5.5, NumPy 1.24.4, MongoDB 7.0 and PostgreSQL 17. Runtime versions, HDFS replication, host ports, Compose service names and the worker resource cap are recorded in [`ARCHITECTURE.md`](ARCHITECTURE.md); they are deployment assumptions, not event fields. Host-published ports must not be substituted for container-network addresses.

For Phase 03B, the configured Spark worker has two cores and 2g while the Kafka topic has three partitions. R02 uses bounded watermark state and requires state-store and batch-duration measurements before production settings are chosen. HDFS replication 1 is the configured single-copy educational target; it does not provide replica redundancy. Mohamed's application log reports Python 3.8, which conflicts with the repository's >=3.11 requirement. The Spark driver and worker versions, Java/Scala versions and Spark/Hadoop client compatibility still require direct runtime verification.


## T12 scoring and persistence drafts

The versioned model manifest, inference validation, score semantics, tri-state rule normalization, decision identities, and draft MongoDB/HDFS/metrics contracts are documented in [T12_SCORING.md](T12_SCORING.md). No model features, production formula, thresholds, production paths, or persistence writes are defined.