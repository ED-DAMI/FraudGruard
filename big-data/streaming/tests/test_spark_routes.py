import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import pytest
from pyspark.sql import Row, functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent))
from fraudguard_t07_test_support import build_producer_event
from streaming.config import StreamConfig
from streaming.routing import start_route_queries
from streaming.schema import KAFKA_SOURCE_SCHEMA
from streaming.session import create_spark_session
from streaming.validation import classify_messages


@pytest.fixture(scope="session")
def spark():
    session = create_spark_session("fraudguard-t07-tests", master="local[2]")
    yield session
    session.stop()


@pytest.fixture
def producer_event():
    return build_producer_event()


def _source_row(event, value=None, offset=0):
    raw = value if value is not None else json.dumps(event, separators=(",", ":"))
    return Row(
        key=event["nameOrig"].encode(),
        value=raw.encode(),
        topic="transactions",
        partition=2,
        offset=offset,
        timestamp=datetime(2025, 1, 1, tzinfo=timezone.utc),
        timestampType=0,
    )


def test_spark_validation_routes_rows_and_preserves_kafka_metadata(spark, producer_event):
    malformed_event = dict(producer_event, isFraud="1")
    rows = [
        _source_row(producer_event, offset=11),
        _source_row(producer_event, json.dumps(malformed_event), offset=12),
        Row(
            key=b"C100",
            value=None,
            topic="transactions",
            partition=2,
            offset=13,
            timestamp=datetime(2025, 1, 1, tzinfo=timezone.utc),
            timestampType=0,
        ),
    ]
    source = spark.createDataFrame(rows, KAFKA_SOURCE_SCHEMA)
    valid, quarantine = classify_messages(source)

    valid_rows = valid.collect()
    quarantine_rows = quarantine.collect()
    assert len(valid_rows) == 1
    assert len(quarantine_rows) == 2
    accepted = valid_rows[0]
    assert (accepted.kafka_topic, accepted.kafka_partition, accepted.kafka_offset) == (
        "transactions",
        2,
        11,
    )
    assert accepted.kafka_key == "C100"
    assert accepted.id_transaction == producer_event["id_transaction"]
    assert str(accepted.amount) == "10.250000000000000000"
    rejected = quarantine_rows[0]
    assert rejected.error_code == "prohibited_field"
    assert rejected.source_offset == 12
    assert rejected.raw_value_sha256
    assert rejected.sanitized_value is None
    assert "isFraud" not in rejected.error_detail
    assert "isFraud" not in rejected.diagnostic_context
    tombstone = next(row for row in quarantine_rows if row.source_offset == 13)
    assert tombstone.error_code == "malformed_json"
    assert tombstone.raw_value_bytes == 0
    assert tombstone.raw_value_sha256 == "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"


def _wait_for_progress(query):
    deadline = time.monotonic() + 15
    while query.lastProgress is None and time.monotonic() < deadline:
        time.sleep(0.1)
    assert query.lastProgress is not None


def _read_json_output(path):
    records = []
    for output_file in sorted(path.rglob("*.json")):
        for line in output_file.read_text(encoding="utf-8").splitlines():
            if line.strip():
                records.append(json.loads(line))
    return records


def test_local_structured_streaming_resume_and_quarantine_checkpoint(
    spark, producer_event, tmp_path
):
    valid_output = tmp_path / "valid-output"
    quarantine_output = tmp_path / "quarantine-output"
    config = StreamConfig(
        bootstrap_servers="synthetic-test-only",
        checkpoint_location=str(tmp_path / "checkpoints"),
        trigger_interval="250 milliseconds",
        valid_output=f"json:{valid_output}",
        quarantine_output=f"json:{quarantine_output}",
    )

    def start_test_queries():
        rate = (
            spark.readStream.format("rate")
            .option("rowsPerSecond", 10)
            .option("numPartitions", 1)
            .load()
        )
        source_row_number = F.col("value") + F.lit(1)
        identity_input = F.concat(
            F.lit("fraudguard-paysim-v1\n"),
            F.lit(producer_event["dataset_fingerprint"]),
            F.lit("\n"),
            source_row_number.cast("string"),
        )
        event_expression = F.struct(
            F.lit(producer_event["contract_version"]).alias("contract_version"),
            F.concat(F.lit("ps1:"), F.sha2(identity_input, 256)).alias("id_transaction"),
            F.lit(producer_event["dataset_fingerprint"]).alias("dataset_fingerprint"),
            source_row_number.alias("source_row_number"),
            F.lit(producer_event["step"]).alias("step"),
            F.lit(producer_event["event_time_utc"]).alias("event_time_utc"),
            F.lit(producer_event["event_time_mapping_id"]).alias("event_time_mapping_id"),
            F.lit(producer_event["event_time_kind"]).alias("event_time_kind"),
            F.lit(producer_event["producer_sent_at_utc"]).alias("producer_sent_at_utc"),
            F.lit(producer_event["type"]).alias("type"),
            F.lit(producer_event["amount"]).alias("amount"),
            F.lit(producer_event["nameOrig"]).alias("nameOrig"),
            F.lit(producer_event["nameDest"]).alias("nameDest"),
        )
        valid_payload = F.to_json(event_expression)
        source = rate.select(
            F.lit("C100").cast("binary").alias("key"),
            F.when(F.col("value") % 2 == 0, valid_payload)
            .otherwise(F.lit("{malformed json"))
            .cast("binary")
            .alias("value"),
            F.lit("transactions").alias("topic"),
            F.lit(0).cast("int").alias("partition"),
            F.col("value").cast("long").alias("offset"),
            F.col("timestamp"),
            F.lit(0).cast("int").alias("timestampType"),
        )
        valid_rows, quarantine_rows = classify_messages(source)
        return start_route_queries(valid_rows, quarantine_rows, config)

    valid_query, quarantine_query = start_test_queries()
    try:
        _wait_for_progress(valid_query)
        _wait_for_progress(quarantine_query)
        first_valid_id, first_valid_run_id = valid_query.id, valid_query.runId
        first_quarantine_id, first_quarantine_run_id = quarantine_query.id, quarantine_query.runId
        assert first_valid_id != first_quarantine_id
        assert valid_query.isActive and quarantine_query.isActive
        assert valid_query.lastProgress["numInputRows"] > 0
        assert quarantine_query.lastProgress["numInputRows"] > 0
    finally:
        valid_query.stop()
        quarantine_query.stop()

    first_valid_offsets = {row["kafka_offset"] for row in _read_json_output(valid_output)}
    first_quarantine_offsets = {
        row["source_offset"] for row in _read_json_output(quarantine_output)
    }
    assert first_valid_offsets
    assert first_quarantine_offsets

    valid_query, quarantine_query = start_test_queries()
    try:
        _wait_for_progress(valid_query)
        _wait_for_progress(quarantine_query)
        assert valid_query.id == first_valid_id
        assert quarantine_query.id == first_quarantine_id
        assert valid_query.runId != first_valid_run_id
        assert quarantine_query.runId != first_quarantine_run_id
        assert valid_query.isActive and quarantine_query.isActive
        assert valid_query.lastProgress["numInputRows"] > 0
        assert quarantine_query.lastProgress["numInputRows"] > 0
    finally:
        valid_query.stop()
        quarantine_query.stop()

    all_valid = _read_json_output(valid_output)
    all_quarantine = _read_json_output(quarantine_output)
    all_valid_offsets = [row["kafka_offset"] for row in all_valid]
    all_quarantine_offsets = [row["source_offset"] for row in all_quarantine]
    assert first_valid_offsets <= set(all_valid_offsets)
    assert first_quarantine_offsets <= set(all_quarantine_offsets)
    assert set(all_valid_offsets) - first_valid_offsets
    assert set(all_quarantine_offsets) - first_quarantine_offsets
    assert len(all_valid_offsets) == len(set(all_valid_offsets))
    assert len(all_quarantine_offsets) == len(set(all_quarantine_offsets))
    assert Path(config.valid_checkpoint_location, "offsets").is_dir()
    assert Path(config.quarantine_checkpoint_location, "offsets").is_dir()
    assert config.valid_checkpoint_location != config.quarantine_checkpoint_location


def test_checkpoint_paths_are_distinct_and_configurable(tmp_path):
    config = StreamConfig(
        bootstrap_servers="synthetic-test-only",
        checkpoint_location=str(tmp_path / "chosen-checkpoint-root"),
    )
    config.validate()
    assert config.valid_checkpoint_location.endswith("/valid")
    assert config.quarantine_checkpoint_location.endswith("/quarantine")
    assert config.valid_checkpoint_location != config.quarantine_checkpoint_location


def test_invalid_event_time_anchor_is_rejected_before_query_start(spark):
    source = spark.createDataFrame([], KAFKA_SOURCE_SCHEMA)
    with pytest.raises(ValueError, match="timezone-aware UTC"):
        classify_messages(source, datetime(2025, 1, 1))


def test_spark_session_uses_configured_d_storage_paths(spark):
    spark_dir = os.environ.get("FRAUDGUARD_SPARK_LOCAL_DIR")
    ivy_dir = os.environ.get("FRAUDGUARD_IVY_CACHE")
    if spark_dir:
        assert spark.sparkContext.getConf().get("spark.local.dir") == spark_dir
    if ivy_dir:
        assert spark.sparkContext.getConf().get("spark.jars.ivy") == ivy_dir
