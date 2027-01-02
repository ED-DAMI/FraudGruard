# Phase 03A/03B - T08 Rule Reference and Spark Plan

Phase 03A pure-Python reference rules are committed; Phase 03B Spark adapters are in progress and unexecuted. GitHub issue #48 remains OPEN. No adapter is connected to the T07 Kafka runner, and no change is made to the 0.2-draft Kafka contract.

## Official task and dependencies

Issue #48, [T08 Implementer les regles de detection](https://github.com/ED-DAMI/FraudGruard/issues/48), requires:

- Emptied-account detection when the amount equals the full pre-transaction balance.
- A transaction-burst rule with an event-time window and watermark.
- An abnormal-amount threshold by transaction type.
- Configurable thresholds.
- A boolean from every rule and positive and negative tests for each rule.

The issue depends on #43 and #47. Issue #43 is CLOSED, but its issue body still has unchecked requirements and no exploration report is present in this repository. Previous-balance semantics and production thresholds remain unverified. Issue #47 is OPEN and Spark 3.5.5 runtime and restart behavior remain unverified.

## Shared result contract

Each rule has a stable ID (R01, R02, R03) and draft version 0.1.0. Results include availability, a boolean match when available, a stable reason code, and sorted deterministic evidence. Unavailable input is represented as `available=false` and `matched=null`; it is never silently treated as safe. This result shape is a proposal because issue #48's boolean acceptance criterion does not define missing-input behavior.

Rule functions take narrow typed arguments. They do not accept raw Kafka dictionaries and do not read `isFraud`, `isFlaggedFraud`, post-transaction balances, or other label/outcome fields.

## R01 - Emptied account

The reference function accepts an exact `Decimal` amount and a separately supplied synthetic pre-transaction balance. It does not add a balance field to the live event schema.

For a positive valid balance, the result matches exactly when amount equals balance. A zero prior balance returns false because the transaction did not empty a previously funded account. A missing balance, invalid or negative amount/balance, non-finite number, or amount greater than balance is unavailable. A missing balance is never a safe result.

Synthetic tests cover full and partial depletion, zero and negative balance, missing balance, inconsistent amount/balance, and fractional precision. They do not establish that PaySim `oldbalanceOrg` is semantically suitable or available at inference time.

## R02 - Sender transaction bursts

The reference uses `nameOrig` as provisional sender scope and integer `step` as simulated-hour event time. Window widths and watermark delays are integer steps. Tumbling windows are half-open and anchored at step 1: `[start_step, end_step_exclusive)`. A burst matches when unique sender transactions in a window meet or exceed the configured count threshold.

The reference watermark is maximum observed step minus configured delay. An event is late when its step is less than the watermark; an event exactly at the watermark is accepted by this reference convention. A late event is either dropped or returned as unavailable according to explicit configuration; it is never counted. No production default is selected.

Transaction IDs are deduplicated before counting. An identical repeated ID is unavailable and not counted twice. Reusing an ID with a different sender or step is a conflict and is not counted. The reference retains its ID set and window counts for its lifetime, so memory use is unbounded; it is test/reference code, not a long-running state store.

PaySim steps represent simulated hours. The reference uses whole-step windows and does not invent sub-hour timestamps. The Phase 03B Spark adapter validates the configured synthetic hour-boundary `event_time_utc`, deduplicates IDs within watermark state, and aggregates by sender and anchor-aligned tumbling window. Duplicate retention is bounded; replay after state eviction, checkpoint loss, or a new checkpoint can count again. The Spark 3.5.5 plan remains unexecuted.

## R03 - Abnormal amounts

Configuration is an explicit mapping from supported PaySim transaction types to finite, non-negative `Decimal` thresholds. An amount matches only when it is strictly greater than its type's threshold; equality is false. Missing configuration or unsupported type is unavailable. No default or fallback threshold exists.

Tests use synthetic-only values: PAYMENT 100.00 and TRANSFER 500.00. These values are fixtures, not production thresholds. Tests cover exact boundaries, above/below values, missing or invalid configuration, unsupported types, and fractional precision.

## Decisions still needed

Walid should provide the T03 analysis or confirm whether a report exists elsewhere, validate previous-balance meaning and availability, and propose justified per-type thresholds. Israe and Mohamed should confirm sender-only scope, window alignment and width, count threshold, watermark delay, late-event handling, duplicate-ID retention, and missing-input behavior. The team should decide how unavailable results fit issue #48's boolean wording.

Before production use, connect the rules to an agreed Spark 3.5.5 stateful pipeline, validate in the approved Linux runtime, and agree output schemas with downstream owners.

R02 validates both `event_time_kind` and `event_time_mapping_id` against the configured step-1 UTC anchor.

## Phase 03B - Distributed Spark adapters (implemented, unexecuted)

The adapters are in `big-data/streaming/rules/spark_adapters.py`. R01 and R03 use Spark SQL expressions over DecimalType columns; they do not convert money to floating point or use Python UDFs. Rule outputs carry stable rule ID/version, configuration version/status, boolean match when available, nullable match when unavailable, reason code, and structured evidence.

Configuration status is explicit. Production configs default to `pending` and carry no balance or thresholds. A synthetic test config must be marked `synthetic_test_only`; an `approved` config requires an approval reference. R01 is unavailable by default. A previous balance is not added to Kafka. R03 is unavailable when the config is pending or a type has no configured threshold. No threshold has been proposed for production.

R02 uses a Spark 3.5.5 native event-time plan: validate the synthetic hour boundary against the configured step-1 anchor; apply one-hour-per-step event time; set a watermark in integer simulated hours; use `dropDuplicatesWithinWatermark` on `id_transaction`; then aggregate by sender and aligned tumbling window in append mode. The reference helper `summarize_burst_windows` remains a pure-Python final-window oracle for the same accepted event order.

R02 output is a **finalized sender-window aggregate**, not a transaction-level decision or changing alert. A window is written once after Spark's watermark passes the end, so the rule does not make an earlier transaction decision using future rows. A transaction with no/mismatched synthetic event time is emitted separately as unavailable. A late event within the configured watermark delay is guaranteed to be eligible for aggregation; older events may or may not be processed by Spark. The Spark adapter currently supports configured DROP only. `REPORT_UNAVAILABLE` is rejected because native window aggregation cannot also produce a precise per-record late rejection; that needs a separate checkpointed stage.

Spark deduplication and window counts use state stores. Watermarks expire old dedup IDs and closed windows; same-checkpoint restart restores that state if the query plan/state schema stays compatible. Protection is bounded by watermark retention, not a permanent ID ledger. Losing the checkpoint or starting with a new checkpoint can allow historical IDs to be counted again. The two built-in stateful operators are used in Append mode; Spark 3.5.5 disallows chaining stateful operators in Update/Complete mode, and an arbitrary `mapGroupsWithState` stage cannot be followed by another stateful stage in Append mode. The native plan avoids that unsupported combination.

The retained Spark 3.5.5 tests cover exact Decimal behavior, reference agreement on on-time synthetic events, sender/window boundaries, duplicate IDs, a late event still within watermark, multi-batch window finalization, state removal and same-checkpoint restart. They have not been executed because the available local environment is PySpark 4.3.0 and the approved 3.5.5 runtime remains unavailable. Local reference/configuration tests are separate and do not validate the Spark runtime.

Remaining approvals: Walid's #43 report/thresholds and balance semantics; Mohamed's Python 3.11 alignment for the Spark 3.5.5 driver and workers, Java/Scala runtime compatibility, and durable checkpoint placement; team decision on production R02 window/count/watermark values and whether late records should be separately reported.
R02 validates both `event_time_kind` and `event_time_mapping_id` against the configured step-1 UTC anchor. The Spark deduplicator keys only on `id_transaction`; it suppresses repeats but does not compare the repeated payload to detect a conflicting sender or step. The T06 identity contract is expected to reproduce those source fields for a repeated ID. A conflict audit would require another bounded stateful stage and is not claimed here.

## Confirmed resource envelope and runtime checks

The team configuration sets Spark 3.5.5, a worker allocation of two cores and 2g, and three Kafka partitions. Keep R02 state bounded with the configured watermark, avoid driver-global state, and measure state-store size, removed-state rows and batch duration before choosing any production window or watermark values. Three Kafka partitions do not imply three simultaneously available worker cores. The Spark adapters remain unexecuted; no throughput or capacity claim is made.

The connector target is `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5` ([Spark 3.5.5 Kafka guide](https://spark.apache.org/docs/3.5.5/structured-streaming-kafka-integration.html)). Actual image Java, Python and Scala versions and Spark-to-Hadoop 3.4.1 client compatibility must be inspected after images are available. Runtime config does not establish that services are healthy or running.
