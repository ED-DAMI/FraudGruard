# Scientific and Data Guardrails

**Status:** Phase 00.5 guardrails, contract revision 0.2-draft. These rules constrain implementation and evaluation; they do not choose a model, feature set or threshold.

## Label separation

1. `isFraud` is a label only. It must never enter an inference event, rule input, MLlib feature vector, real-time decision, alert document or scored HDFS row.
2. Keep the label in a separate offline dataset. Join it to completed predictions by deterministic `id_transaction` only for training/evaluation after the professor confirms T01. Until then, label-based model training is pending.
3. `isFlaggedFraud` is excluded from the initial inference contract. It is a source-provided flag and is not silently promoted to a feature or rule input.
4. Quarantine records must not persist values of either fraud flag. If a prohibited field appears in a malformed Kafka value, retain its digest and source coordinates, not its value.

The T07 parser rejects `isFraud`, `isFlaggedFraud`, both post-transaction balance fields and both unvalidated previous-balance fields before the valid inference projection is created. It also rejects any unrecognized event key rather than allowing Spark's explicit struct projection to discard it. Quarantine output stores only rejection codes, Kafka coordinates, payload digest/size and safe diagnostic context.

## Feature and rule timing

- The initial design is pre-transaction. Exclude `newbalanceOrig` and `newbalanceDest` from inference and rules because they describe post-transaction state and may reveal outcomes in this simulated dataset.
- `oldbalanceOrg` and `oldbalanceDest` are candidates for previous-state context only. Verify they are available at the decision point and inspect how PaySim generated them before using them in a feature or the emptied-account rule. Do not assume the field name alone proves decision-time availability.
- Do not invent features. Walid owns the explored feature list and model feature schema. Rules use only the inputs explicitly approved for those rules.
- Do not invent thresholds. Rule thresholds and any model decision cutoff require exploration results and team approval. Keep values configurable after approval and version the configuration.
- The emptied-account rule resembles the simulated fraud behavior described by PaySim. Evaluate how it behaves against the labelled offline set after predictions are produced; do not use the label to build or tune a live rule.

## Time and ordering

- PaySim `step` denotes a simulated hourly interval. It is not an exact transaction timestamp.
- A configured UTC hour-boundary timestamp may be derived from `step` for Spark event-time windows. Store the mapping/version and retain the original `step`.
- Do not add jitter, sequence fractions or other sub-hour values and present them as observed transaction times. Stable source row number is an ordering tie-breaker, not elapsed time.
- Keep event-time coordinates separate from actual producer, processing and persistence wall-clock timestamps. Measure pipeline latency with the latter.
- Watermarks, window duration, late-event handling and account scope must be documented before the burst rule is considered defined.

## Identity and duplicate handling

- A deterministic ID is based on exact source-file fingerprint plus stable logical source row number. Do not use a payload-only hash as the transaction identity; identical rows may be distinct observations.
- Preserve `(step, source_row_number)` ordering across replay-speed changes and restarts.
- Deduplication is by stable transaction/run identity at sinks. Never silently collapse distinct source row numbers because their payload values happen to match.

## Score interpretation and evaluation

- `score_risque` is a model output, not automatically a probability. Record model version, feature-schema version and score semantics.
- Call a score a calibrated fraud probability only if Walid documents the calibration method and validates it on an appropriate holdout.
- Report rule-only, model-only and combined evaluation separately, with the split and metric definitions stated. Do not let the label affect online state or decision logic.
- PaySim is synthetic and its hourly step is coarse. Results describe this dataset and replay setup; they do not establish production timing or real-world fraud performance.

## Review gates

Before accepting implementation work:

- inspect the model feature manifest for forbidden fields;
- inspect rule function inputs for labels, post-transaction balances and unapproved flags;
- confirm the empty-account rule's prior-balance semantics;
- confirm synthetic event-time mapping and window semantics;
- check that labels only join after inference for evaluation;
- confirm metrics distinguish event coordinates from processing clocks;
- review duplicate and restart behavior at MongoDB and HDFS boundaries.
