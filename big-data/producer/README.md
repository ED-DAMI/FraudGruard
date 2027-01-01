# FraudGuard PaySim Kafka Producer

T06 producer for Israe Yaaya. Code is limited to CSV validation, deterministic event creation, chronological replay and Kafka publishing. It does not score transactions or implement Spark rules.

**Wire contract:** 0.2-draft. This explicit draft revision uses id_transaction to match official issue #46 and the README warehouse name. It is not yet an approved downstream interface.

## Official T06 issue

[Issue #46 — [T06] Développer le producteur Python](https://github.com/ED-DAMI/FraudGruard/issues/46) is OPEN, assigned to Israe Yaaya, high priority, effort 2/3, and has no comments.

Objective: simulate transaction arrival.

Requirements:

- Publish JSON to the transactions topic.
- Respect step order with a configurable rate.
- Use the sender account as the Kafka key.
- Generate a deterministic id_transaction.
- Do not send isFraud as a detection variable.

Acceptance criteria:

- Messages are visible in the topic.
- Replaying the same source row preserves its ID.

Dependency: issue #44, T04 Docker Compose, assigned to Mohamed. #44 is OPEN and depends on #42, T02 repository preparation, also OPEN. Broker visibility therefore remains a pending integration check; no broker endpoint is assumed here.

## Installation

Python 3.11 or newer is required by the project. The Kafka client is an optional producer-only dependency.

From the repository root:

    uv sync --extra producer

The extra resolves confluent-kafka 2.x. The producer imports it only for live publishing, so synthetic dry runs and unit tests do not need a running broker.

## Architecture and files

Run the module from the big-data directory so Python can resolve the producer package.

- config.py: producer configuration and validation.
- source.py: strict PaySim CSV header/row validation and chronological preflight.
- fingerprint.py: streaming SHA-256 over exact source bytes.
- identity.py: deterministic id_transaction generation.
- events.py: approved JSON projection and synthetic event-time mapping.
- replay.py: pacing calculation.
- publisher.py: dry-run output and Kafka adapter.
- metrics.py: enqueue, delivery, failure and pending counters.
- runner.py: preflight, replay, delivery and final flush.
- cli.py and __main__.py: command-line entry point.
- tests/: synthetic-only automated tests.

## Source contract and memory use

The expected source header is exactly:

    step,type,amount,nameOrig,oldbalanceOrg,newbalanceOrig,nameDest,oldbalanceDest,newbalanceDest,isFraud,isFlaggedFraud

The reader validates the full header and record width, then requires step, type, amount, nameOrig and nameDest. Labels and balance columns are not used to construct an inference event. The source row number is the 1-based logical CSV data-row ordinal after the header and before replay.

The producer makes a byte-for-byte temporary snapshot while computing the SHA-256 fingerprint, then validates and publishes from that same snapshot. This prevents IDs and payloads from diverging if the original file changes after preflight. Copying uses 1 MiB chunks and row-at-a-time CSV processing; temporary disk use is proportional to source size and no external sort is performed. `FRAUDGUARD_PRODUCER_TEMP` selects a dedicated snapshot directory when configured; otherwise the OS temporary directory is used. Cleanup runs after normal completion and failures. A source that changes while the snapshot is copied is rejected. An input whose step decreases is rejected before a publisher is created, so the producer does not silently emit out of order.

## Transaction identity

The event dataset_fingerprint is sha256:<hex digest> over the exact source file bytes.

The producer computes:

    SHA256("fraudguard-paysim-v1\n" + dataset_fingerprint + "\n" + source_row_number)

and prefixes the resulting hex digest with ps1:. Equal payloads on different source rows get different IDs. The same file and row reproduce the same ID. Changing the file bytes intentionally changes the fingerprint and IDs.

## Replay and time semantics

Replay order is (step, source_row_number). Source rows with the same step retain source order. Any decrease in step aborts the entire run during preflight before Kafka construction or dry-run event output.

Speed is simulated hours per wall-clock hour:

- --speed 1 means one simulated hour per wall-clock hour.
- --speed 3600 means one simulated hour per wall-clock second.
- Rows within the same step have no replay delay.
- Replay speed does not affect source identity or synthetic event time.

With --event-time-anchor set to a UTC hour boundary, the producer maps step 1 to the anchor and step N to anchor + (N - 1) hours. event_time_kind is synthetic_hour_boundary and event_time_mapping_id is step-1-at-anchor-v1. This is a declared synthetic bucket boundary, not an observed transaction timestamp. No sub-hour time is generated. Without an anchor, synthetic event-time fields are null. producer_sent_at_utc is the actual wall-clock send time.

## CLI usage and configuration

The topic defaults to transactions. Live publishing requires a broker value provided by Mohamed; no default endpoint is embedded.

From the repository root, install dependencies and then run from big-data:

    Set-Location big-data
    uv run --project .. --extra producer python -m producer --help

Dry-run a small synthetic fixture:

Copy this synthetic-only sample into an untracked temporary file at ..\data\synthetic_paysim.csv:

    step,type,amount,nameOrig,oldbalanceOrg,newbalanceOrig,nameDest,oldbalanceDest,newbalanceDest,isFraud,isFlaggedFraud
    1,TRANSFER,10.25,C100,100.00,89.75,C200,0.00,10.25,0,0
    1,TRANSFER,10.25,C100,100.00,89.75,C200,0.00,10.25,0,0
    3,TRANSFER,5.00,C300,20.00,15.00,C400,0.00,5.00,0,0

    uv run --project .. --extra producer python -m producer ..\data\synthetic_paysim.csv --dry-run --limit 2 --speed 3600 --event-time-anchor 2025-01-01T00:00:00Z

Live publishing after an approved broker value is provided:

    $env:FRAUDGUARD_KAFKA_BOOTSTRAP_SERVERS = "<value provided by Mohamed>"
    uv run --project .. --extra producer python -m producer ..\data\paysim.csv --speed 3600 --topic transactions

Options:

- --bootstrap-servers: broker configuration; alternatively use FRAUDGUARD_KAFKA_BOOTSTRAP_SERVERS.
- --topic: topic name; default transactions.
- --speed: positive simulated-hours-per-wall-hour multiplier; default 3600.
- --limit: optional positive transaction count for demonstrations.
- --event-time-anchor: optional UTC whole-hour anchor for step 1.
- --flush-timeout: seconds to wait for final delivery callbacks; default 30.
- --dry-run: print versioned JSON events to stdout without Kafka.

## Kafka event example

This example is illustrative; the fingerprint, ID and producer timestamp depend on the source file and run.

    {
      "contract_version": "0.2-draft",
      "id_transaction": "ps1:<sha256-from-fingerprint-and-row>",
      "dataset_fingerprint": "sha256:<source-file-digest>",
      "source_row_number": 1,
      "step": 1,
      "event_time_utc": "2025-01-01T00:00:00Z",
      "event_time_mapping_id": "step-1-at-anchor-v1",
      "event_time_kind": "synthetic_hour_boundary",
      "producer_sent_at_utc": "<actual UTC send time>",
      "type": "TRANSFER",
      "amount": "10.25",
      "nameOrig": "C100",
      "nameDest": "C200"
    }

The Kafka message key is the UTF-8 nameOrig sender ID. Burst-rule account scope still needs team confirmation.

## Delivery tracking and error handling

The live adapter uses confluent-kafka (librdkafka), JSON bytes, acks=all, producer idempotence enabled and a bounded message timeout. The client handles transient broker retries within that timeout; the application does not resubmit a callback failure. Delivery callbacks are polled during replay and during the final flush. The summary reports enqueued, acknowledged, failed, pending and elapsed counts. An enqueue failure or failed delivery returns a non-zero exit status; pending messages after flush are reported as unacknowledged.

Producer idempotence protects broker retries within a producer session under Kafka's supported configuration. It does not deduplicate a complete file replay or a restart with a new producer session. Deterministic id_transaction lets downstream systems detect those repeats; this producer does not claim end-to-end exactly-once behavior.

SIGINT and SIGTERM request a graceful stop. Replay stops before the next record or wait, flushes pending messages, and reports any unacknowledged records.

## Testing

Run the synthetic-only unit suite from the repository root:

    uv sync --extra test
    python -m pytest -q big-data/producer/tests

Tests cover header and row validation, stable identity, identical rows, source order, unsorted input rejection before publishing, replay pacing, synthetic time, forbidden field exclusion, sender keys, limits, delivery callbacks, pending flush, dry-run output and graceful stop. No test downloads PaySim or requires Kafka.

## Known limitations and acceptance status

- [x] JSON event construction and configurable topic, default transactions.
- [x] Chronological source validation and configurable replay pace.
- [x] Sender account Kafka key.
- [x] Deterministic ID from source fingerprint and logical source row.
- [x] isFraud and isFlaggedFraud excluded from event values.
- [x] Same source row produces the same ID in repeated synthetic runs.
- [ ] Acceptance criterion: messages visible in the actual Kafka topic. Pending integration because issue #44 and #42 are open and Mohamed has not supplied a broker endpoint.
- [x] Synthetic unit tests; latest local result is recorded in the Phase 01 report.

The producer requires the canonical PaySim CSV header, validates the whole source before publishing, and fails closed on unsorted or malformed input. No external sorting is performed. It does not implement Spark Streaming, fraud rules or MLlib scoring. Previous-balance fields remain omitted pending validation. No full PaySim download was used for implementation or tests.
