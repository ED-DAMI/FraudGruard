# Streaming Architecture

**Status:** Phase 00.5 draft, contract version 0.2-draft. Proposals below are not approved team interfaces.

## Status and scope

- **Verified in the supplied snapshot:** the README describes PaySim replay through Python and Kafka, Spark Structured Streaming for rules and MLlib, MongoDB alerts, HDFS results and batch training, followed by Talend/PostgreSQL/Power BI. The project has only scaffolding for these components.
- **Proposed:** the module boundaries, message flow, recovery behavior and contracts in this document.
- **Pending:** T01 professor validation; infrastructure details from Mohamed; model and feature contract from Walid; downstream warehouse mapping with Asmae.

This architecture covers Israe's T06, T07, T08 and T12 responsibilities. It does not define service endpoints, broker addresses, deployment settings, model features, rule thresholds or database credentials.

## Logical flow

```mermaid
flowchart LR
    CSV[PaySim source file] --> R[Producer source reader]
    R --> I[Stable source identity and chronological replay]
    I --> K[Kafka transactions topic]
    K --> P[Spark schema parse and validation]
    P -->|valid, label-free event| D[Pre-transaction detection projection]
    P -->|invalid or unsupported| Q[Sanitized quarantine record]
    D --> F[Rule evaluation]
    D --> M[Walid-provided MLlib model contract]
    F --> A[Consolidated risk decision]
    M --> A
    A --> MG[MongoDB alert upsert]
    A --> H[HDFS scored transaction output]
    Q --> HQ[HDFS quarantine output]
    CSV -. isolated offline labels, subject to T01 .-> B[Walid batch training and evaluation]
    MG --> T[Asmae warehouse integration]
    H --> T
```

The CSV producer reads source rows but emits only the inference contract. If T01 permits `isFraud` as a training label, it stays in an isolated offline dataset and is joined to completed scores only for evaluation. It never enters the live rules or model feature vector. `isFlaggedFraud` is also omitted from the initial inference contract.

## Component responsibilities

| Work | Owner | Contract dependency |
|---|---|---|
| T06: Python producer, configurable replay speed, chronological order, deterministic IDs | Israe | Mohamed confirms Kafka topic/runtime configuration; dataset fingerprint and source file are pinned for a replay. |
| T07: Spark Structured Streaming, explicit schemas, durable checkpoints, invalid-message isolation | Israe | Mohamed confirms durable HDFS locations and runtime; event-time policy is agreed before event-time windows are enabled. |
| T08: emptied-account, burst and abnormal-amount rules | Israe | Walid supplies exploration evidence for thresholds; the team validates previous-balance availability, account scope, event-time mapping and late-event behavior. |
| T12: model integration, `score_risque`, MongoDB alerts, HDFS results, duplicate prevention and latency measurement | Israe | Walid supplies an immutable MLlib artifact and feature/score contract. Mohamed supplies storage/runtime conventions. Asmae aligns warehouse consumption. |
| Kafka/HDFS infrastructure and persistence conventions | Mohamed | Broker and filesystem details are intentionally not specified here. |
| Exploration, features, MLlib training and evaluation | Walid | Feature allowlist, artifact, model version, score semantics and threshold evidence must be published before streaming integration. |
| PostgreSQL warehouse, Talend, SCD2 and Power BI | Asmae | Consumes agreed IDs, scores, rule results and timestamps; label use in the warehouse remains separate from inference. |
| T01: PostgreSQL acceptance and `isFraud` training-label permission | Professor, pending | No training-label use is approved until this is confirmed. |

## Processing boundaries

1. **Source and replay:** assign a stable row ordinal while parsing the CSV. Compute the source fingerprint once over a byte-for-byte snapshot. Preflight the source in `(step, source_row_number)` order and reject any decrease before publishing; no external sort is performed. Replay speed changes wall-clock pacing only and never changes the source ID or order.
2. **Kafka:** use the sender account (`nameOrig`) as the proposed message key so events for one sender route to one partition. This proposal depends on the burst rule being defined over outgoing sender activity. Kafka ordering does not establish a real-world timestamp.
3. **Spark ingestion:** read Kafka's transport fields explicitly and parse the value with the versioned business schema. Reject malformed payloads, missing required values, invalid types and unsupported contract versions. Route rejects separately and do not score them.
4. **Rules and inference:** pass a label-free, pre-transaction projection to both consumers. Rule definitions and model features are independently versioned. A missing or incompatible model contract must not silently produce a fabricated score.
5. **Persistence:** write consolidated alert decisions to MongoDB using a deterministic upsert key. Write scored transaction rows and sanitized rejects to separate HDFS datasets. Downstream warehouse loading is an Asmae integration boundary.

## Event time and ordering

PaySim `step` is an hourly simulation coordinate, not an observed timestamp for an individual transaction. A timestamp may be derived only from an explicitly configured, fixed UTC anchor and a documented mapping. The proposed mapping treats each step as an hour bucket boundary and does not invent sub-hour time. Keep the original `step` in every output, and keep producer send time separate from synthetic event time.

The producer's explicit mapping convention defines the configured UTC anchor as the synthetic hour boundary for step 1; step N maps to anchor plus (N - 1) hours. It adds no sub-hour values and marks the result synthetic. The team should confirm this convention before downstream event-time windows depend on it; retain `step` as the source coordinate.

## Recovery and idempotency

- Use one durable, stable Spark checkpoint per query. A normal restart resumes offsets from that query checkpoint; checkpoint loss is a new recovery scenario and must be tested explicitly.
- Preserve `id_transaction` across producer restarts and repeated reads of the same dataset. Exact duplicate source rows remain separate because their stable source row numbers differ.
- Make MongoDB writes idempotent with an upsert key derived from transaction identity and a persisted inference-run identity. Reusing the same run identity after restart must update the same logical document.
- Do not treat append-only Parquet or a Spark checkpoint as a complete HDFS idempotency guarantee. The proposed HDFS writer stages each deterministic Spark batch under a stable query/run/batch identity, publishes a commit marker or atomic final path only after a successful write, and skips a batch already marked committed. HDFS records retain `id_transaction` and `inference_run_id`; readers or a later compaction job deduplicate on that pair.
- A new intentional replay/run may create a new inference-run identity. Cross-run retention and compaction policy are unresolved and belong with Mohamed and Asmae.

## Failure handling

Invalid input is isolated with a machine-readable rejection reason. Sink failures must not cause successful source offsets to be treated as safely persisted; the implementation must define batch commit ordering and prove it with restart tests. Metrics distinguish parse, rule/model, and sink stages. No component should silently discard an event or interpret a missing score as zero.

## Phase 02 T07 implementation status

The feature branch has a modular consumer under big-data/streaming. It applies the 0.2-draft event schema, validates raw JSON fields before projection, verifies deterministic IDs and sender keys, converts amount to DecimalType(38,18), and separates valid and sanitized quarantine records with distinct checkpoint paths. Python-level validation and producer contract checks pass. The latest Spark metadata-routing test fails during quarantine collection when a Windows Python worker connection is aborted; the restart test fails before query startup because HADOOP_HOME and hadoop.home.dir are unset. Both tests remain unchanged for Linux execution. Latest upstream selects Spark 3.5.5 while this branch still has provisional Spark 4.3.0/Scala 2.13 dependencies, and the uv.lock merge preview conflicts. Kafka ingestion, checkpoint recovery and team runtime alignment remain pending.

The job supports console output for development and separately configured JSON destinations. No HDFS, MongoDB or broker endpoint is embedded. Local Spark validation/routing and Python-worker execution pass. The retained local restart test fails before query startup because Windows has neither `HADOOP_HOME` nor `hadoop.home.dir` configured; it remains to run in Mohamed's supported Docker/Linux runtime. Kafka consumption, durable checkpoint recovery and the deployed connector/runtime remain pending the T04 infrastructure handoff and T07 integration review.
