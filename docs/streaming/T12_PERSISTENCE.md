# T12 persistence foundations

**Status:** independent contract and local-test implementation only. MongoDB 7.0 and HDFS 3.4.1 have not been exercised by this code; no live writes or service integration are claimed.

## MongoDB alert documents

The adapter accepts a transaction decision or a finalized sender-window alert as separate grains. Transaction documents require `id_transaction`, `decision_id`, model manifest, rules, policy and rule-configuration provenance. Window documents require `window_alert_id`, sender/window details, R02 rule/version and configuration provenance; their `id_transaction` stays null.

The deterministic identity is `ma1:` plus SHA-256 of `(schema version, grain, canonical grain identity)`. Transaction alerts use `id_transaction` as the canonical identity and retain `decision_id` as scoring provenance; sender-window alerts use `window_alert_id`. Rescoring therefore upserts the same canonical transaction document. Whether to retain historical decisions or replace the current transaction alert remains a pending team decision. The writer issues `replace_one({_id: deterministic_id}, document, upsert=True)`. A retry therefore addresses the same document. Retries are bounded and use a configurable delay; a final failure is surfaced. The small protocol is tested with a fake collection, without a `pymongo` dependency.

Decimal amounts and risk scores serialize as fixed-point text. Binary floating-point transaction amounts are rejected. Missing model/risk scores keep their status and null value. No rule or model score is converted into an alert cutoff here.

The single-document replacement policy is still a proposal. Confirm whether transaction documents are current-state by scoring configuration or whether approved model/policy changes should keep document history. Separate collections and storage names are also pending Mohamed/team agreement. Replacing one Mongo document is idempotent; it is not atomic with an HDFS write.

## Scored HDFS batch contract

The local prototype emits JSONL envelopes under schema `scored-transaction-v1`. Each row includes `id_transaction`, deterministic `decision_id`, `processing_run_id`, the versioned explainable decision record, model/rule/policy provenance, and explicit unavailable score statuses. Decimal fields remain exact text. Finalized sender-window alerts are a separate grain and must not be passed as scored transaction rows.

The proposed batch identity is `hb1:` plus SHA-256 of `(query_id, processing_run_id, batch_id)`. A run ID must be stable across restart of the same logical query; starting a deliberately new run uses a new ID. The prototype:

1. Validates rows and deduplicates by canonical `id_transaction`. Exact replay content is omitted, including when producer/send metadata or processing-run metadata changes. Conflicting decision content sharing one `id_transaction` fails rather than creating another canonical transaction row. `decision_id` is retained as provenance and is checked so one decision identity cannot point to multiple transactions.
2. Compares each canonical transaction against previously committed local batches. New scoring content for an already committed `id_transaction` is a conflict. Whether rescoring replaces the current row or retains historical decision records is unresolved and requires team agreement; the current prototype refuses ambiguous history rather than duplicating the transaction.
3. Writes `records.jsonl` and a digest/count manifest under a deterministic staging directory.
4. Writes `_COMMIT.json` last, then renames the staged directory into the committed area. A repeat of a committed batch returns without appending. A restart that finds a valid staged commit marker verifies hashes and finishes the rename. An incomplete stage without a marker can be rewritten.

`LocalFilesystemBatchStore` is a test double. Its same-filesystem atomic replacements and directory rename do **not** establish HDFS 3.4.1 guarantees. The HDFS adapter must verify directory rename behavior, permission/ownership, visibility, write/close durability, concurrent writers, recovery after worker/container loss, and commit-marker publication. One writer per `(query, run, batch)` is assumed. Checkpoint state alone and append-only Parquet alone do not establish sink idempotency. The local prototype scans committed JSONL to detect duplicate decisions; that is intentionally simple but not scalable. A production implementation needs a durable key/index or compaction strategy and a measured storage layout.

Separate Mongo and HDFS success markers are needed because the two systems have no shared transaction. A partial sink success is retried independently by its idempotency key and reported for reconciliation; this does not imply end-to-end exactly-once processing.

## Pipeline latency metrics

`calculate_pipeline_latency` returns independent measurements for:

- Producer send to Spark receive.
- Spark receive to scored time.
- Scored time to persistence completion.
- Producer send to persistence completion.

Each duration requires explicit UTC timestamps. Missing inputs return `unavailable`; malformed, non-UTC, or negative intervals return `invalid` with a reason. `synthetic_event_time_utc` is stored as separately labelled metadata and is never subtracted from wall-clock processing timestamps. It represents the PaySim synthetic step mapping, not an observed transaction time. Producer-to-Spark and producer-to-persistence intervals cross host clocks and require clock-synchronization checks before interpreting as latency. In-process monotonic durations should accompany UTC endpoints in production metrics.

## Verification boundary

The Mongo writer, local staging/marker/recovery protocol, deterministic identities, duplicate handling, decimal serialization, unavailable scores, and UTC metric calculations have synthetic tests. No credentials, endpoints, collection names, HDFS paths, pymongo/HDFS client dependencies, or production thresholds are defined. Live MongoDB/HDFS tests remain pending the approved runtime and team interfaces.
