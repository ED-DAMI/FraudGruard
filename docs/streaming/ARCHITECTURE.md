# Streaming Architecture

**Status:** Phase 03B work in progress. Event contracts remain drafts (`0.2-draft`, `t08-rules-0.1-draft`). Mohamed has confirmed the team runtime versions, topic/partition count and resource/port configuration; service health and actual container runtime versions have not been verified.

## Status and scope

- **Verified in the repository:** T06 producer and T07 consumer code are present; T08 reference rules and Spark adapters exist, with Spark 3.5.5 execution still pending. T12 model scoring and production persistence are not implemented.
- **Confirmed by Mohamed:** team runtime target versions and configured host ports are recorded below and match the tracked `.env.example`. These values are configuration, not proof that any service is running.
- **Pending:** T01 professor validation; Walid's #43 exploration artifacts, model and feature contract; production rule inputs and thresholds; actual image Java/Python/Scala and Hadoop-client compatibility; HDFS checkpoint convention; Asmae warehouse mapping.

This architecture covers Israe's T06, T07, T08 and future T12 responsibilities. It records team runtime values and observed Compose service names while keeping application endpoints configurable. It does not define credentials, production model features, rule thresholds or persistent output paths.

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
    F --> T[Transaction-grain R01/R03 results]
    F --> W[Finalized sender-window R02 result]
    T --> A[Transaction-grain risk decision; future T12]
    M --> A
    A --> MG[MongoDB transaction alert; future T12]
    A --> H[HDFS scored transaction output; future T12]
    W --> WA[Separate behavioral window output; policy pending]
    Q --> HQ[HDFS quarantine output]
    CSV -. isolated offline labels, subject to T01 .-> B[Walid batch training and evaluation]
    MG --> T[Asmae warehouse integration]
    H --> T
```

The CSV producer reads source rows but emits only the inference contract. If T01 permits `isFraud` as a training label, it stays in an isolated offline dataset and is joined to completed scores only for evaluation. It never enters the live rules or model feature vector. `isFlaggedFraud` is also omitted from the initial inference contract.

## Component responsibilities

| Work | Owner | Contract dependency |
|---|---|---|
| T06: Python producer, configurable replay speed, chronological order, deterministic IDs | Israe | Topic `transactions`, three partitions, Kafka 3.9.1 and sender key are confirmed as team configuration. Live broker health and delivery remain unverified; dataset fingerprint and source snapshot are pinned for a replay. |
| T07: Spark Structured Streaming, explicit schemas, durable checkpoints, invalid-message isolation | Israe | Spark 3.5.5 and HDFS 3.4.1 are the confirmed targets. Durable checkpoint locations and actual container compatibility/health remain pending. |
| T08: emptied-account, burst and abnormal-amount rules | Israe | The confirmed Kafka topic has three partitions and the Spark worker allocation is two cores/2g. Walid evidence, previous-balance availability, production thresholds and event-time decisions remain pending. |
| T12: model integration, `score_risque`, MongoDB alerts, HDFS results, duplicate prevention and latency measurement | Israe | Spark 3.5.5, Hadoop 3.4.1, MongoDB 7.0 and PostgreSQL 17 are confirmed targets. Walid supplies the immutable model/feature/score contract; Mohamed confirms storage semantics; Asmae aligns warehouse consumption. |
| Kafka/HDFS infrastructure and persistence conventions | Mohamed | Runtime versions and configured ports are recorded below. Actual service health, checkpoint paths, credentials and data-retention behavior still require runtime handoff. |
| Exploration, features, MLlib training and evaluation | Walid | Feature allowlist, artifact, model version, score semantics and threshold evidence must be published before streaming integration. |
| PostgreSQL warehouse, Talend, SCD2 and Power BI | Asmae | Consumes agreed IDs, scores, rule results and timestamps; label use in the warehouse remains separate from inference. |
| T01: PostgreSQL acceptance and `isFraud` training-label permission | Professor, pending | No training-label use is approved until this is confirmed. |

## Processing boundaries

1. **Source and replay:** assign a stable row ordinal while parsing the CSV. Compute the source fingerprint once over a byte-for-byte snapshot. Preflight the source in `(step, source_row_number)` order and reject any decrease before publishing; no external sort is performed. Replay speed changes wall-clock pacing only and never changes the source ID or order.
2. **Kafka:** use `nameOrig` as the message key for sender-based partitioning on the confirmed `transactions` topic with three partitions. Kafka provides offset order within each partition only. Under a fixed partition count and stable keyed partitioner, a sender maps consistently to one partition; other senders may share it. Chronological producer submission does not create a global order across partitions or turn PaySim `step` into an observed timestamp. Changing partition count may remap keys.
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

## Confirmed team runtime configuration (configuration only)

The following values were confirmed by Mohamed and match `.env.example`. The Compose file and defaults do not demonstrate that services or containers are running. Host bindings are configurable; a container client must use the Compose network address rather than substitute a host-published port.

| Component | Confirmed target/configuration | Compose-network address from current Compose | Host binding/configured UI |
|---|---|---|---|
| Kafka | 3.9.1; topic `transactions`; 3 partitions | `kafka:29092` (internal advertised listener) | host port 9092 |
| HDFS | Hadoop 3.4.1; replication 1 | RPC `namenode:9000`; NameNode UI container port 9870 | RPC 9000; UI 9870 |
| Spark | 3.5.5; NumPy 1.24.4; expected Scala binary 2.12; worker allocation 2 cores / 2g | master `spark-master:7077` | master UI 8080; application UI 4040; worker UI 8081 |
| MongoDB | 7.0 | `mongodb:27017` | 27017 |
| PostgreSQL | 17 | `postgres:5432` | 5432 |

The matching artifact is `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5`, as specified by the [Spark 3.5.5 Kafka integration guide](https://spark.apache.org/docs/3.5.5/structured-streaming-kafka-integration.html). The [Spark 3.5.5 supported runtime documentation](https://spark.apache.org/docs/3.5.5/) lists Java 8/11/17, Scala 2.12/2.13 and Python 3.8+; PySpark also requires the same Python minor on driver and workers. The team image's exact Java, Python and Scala versions have not been inspected. Verify them in available images and verify that Spark's bundled Hadoop client is compatible with the Hadoop 3.4.1 service before integration. Check NumPy 1.24.4 against the actual image Python minor.

For host-side tools, use the configured host binding (for example Kafka `localhost:9092`). Inside Compose, use service addresses (for example Kafka `kafka:29092`, HDFS `namenode:9000`, Spark `spark-master:7077`). Keep all addresses configurable. The Compose file maps host port 4040 to container port 4040 on `spark-master`; the Spark application UI is driver-side, so actual reachability must be checked when the application runs. No service state, port availability or health check is asserted here.

The configured Spark worker has two cores and 2g of memory while Kafka exposes three topic partitions. Keep R02 state bounded by the approved watermark, avoid unbounded driver-side state, and measure state-store size, micro-batch duration and recovery under synthetic load. Three partitions do not mean three tasks can run concurrently on this worker. No throughput or production capacity claim is made. HDFS replication 1 leaves one configured copy and offers no replica redundancy.

Before starting infrastructure, inspect host conflicts for every Compose-published port, including DataNode ports 9864 and 9866. No infrastructure was started and no port-conflict scan was performed for this documentation update. Do not stop unrelated containers or use host port values as container addresses.

## Phase 02 T07 implementation status

The feature branch has a modular consumer under big-data/streaming. It applies the 0.2-draft schema, validates raw JSON fields before projection, verifies deterministic IDs and sender keys, converts amount to DecimalType(38,18), and separates valid and sanitized quarantine records with distinct checkpoint paths. The optional dependency is aligned to Spark 3.5.5 and the Scala 2.12 Kafka connector. The merged upstream image uses apache/spark:3.5.5-python3 and the team Compose adds NumPy 1.24.4. Mohamed's latest streaming log reports Python 3.8 and successful resolution of the Spark Kafka connector. The worker interpreter, Java and Scala versions have not been individually confirmed. Python 3.8 conflicts with the project's declared Python >=3.11 requirement. Mohamed reports active services, while Israe's local Docker engine remains unavailable; no live integration result has been captured. The prior Windows Spark 4.3/Java 21 run had 87 passes and 2 environment failures and does not validate the aligned runtime. Full Spark/Kafka integration remains pending Python runtime alignment and Mohamed's live runner report.

The job supports console output for development and separately configured JSON destinations. No HDFS, MongoDB or broker endpoint is embedded. The Spark application uses only Structured Streaming APIs also available in 3.5.5; no Spark 4-only API is present in the implementation. Kafka ingestion, checkpoint recovery and the deployed connector remain unverified.
