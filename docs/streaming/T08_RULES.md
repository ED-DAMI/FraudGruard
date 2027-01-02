# Phase 03A - T08 Independent Rule Reference

Status: synthetic, pure-Python reference logic is in progress on Israe's feature branch. GitHub issue #48 remains OPEN. These rules are not connected to Spark queries and do not change the 0.2-draft Kafka contract.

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

PaySim steps represent simulated hours. The reference uses whole-step windows and does not invent sub-hour timestamps. A future Spark design should use the producer's configured synthetic hour-boundary `event_time_utc`, watermark, sender/window aggregation, and ID deduplication before counting. Duplicate retention must be coordinated with the watermark; replay after state eviction could count again. Spark 3.5.5 stateful execution has not been run.

## R03 - Abnormal amounts

Configuration is an explicit mapping from supported PaySim transaction types to finite, non-negative `Decimal` thresholds. An amount matches only when it is strictly greater than its type's threshold; equality is false. Missing configuration or unsupported type is unavailable. No default or fallback threshold exists.

Tests use synthetic-only values: PAYMENT 100.00 and TRANSFER 500.00. These values are fixtures, not production thresholds. Tests cover exact boundaries, above/below values, missing or invalid configuration, unsupported types, and fractional precision.

## Decisions still needed

Walid should provide the T03 analysis or confirm whether a report exists elsewhere, validate previous-balance meaning and availability, and propose justified per-type thresholds. Israe and Mohamed should confirm sender-only scope, window alignment and width, count threshold, watermark delay, late-event handling, duplicate-ID retention, and missing-input behavior. The team should decide how unavailable results fit issue #48's boolean wording.

Before production use, connect the rules to an agreed Spark 3.5.5 stateful pipeline, validate in the approved Linux runtime, and agree output schemas with downstream owners. T08 remains open.
