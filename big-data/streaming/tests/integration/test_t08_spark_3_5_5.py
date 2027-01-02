from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
import hashlib
import json
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from streaming.rules import BurstEvent, BurstRuleConfig, LateEventPolicy
from streaming.rules.burst_window_reference import summarize_burst_windows
from streaming.rules.spark_adapters import (
    R01SparkConfig,
    R02SparkConfig,
    R03SparkConfig,
    RuleConfigurationStatus,
    add_r01_result,
    add_r03_result,
    build_r02_unavailable_events,
    build_r02_window_results,
)

ANCHOR = datetime(2025, 1, 1, 0, tzinfo=timezone.utc)


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .appName("fraudguard-t08-spark-3-5-5-tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    if session.version != "3.5.5":
        version = session.version
        session.stop()
        pytest.fail(f"T08 Spark integration requires Spark 3.5.5 exactly; found {version}")
    yield session
    session.stop()


_DEFAULT_EVENT_TIME = object()


def _event(tx_id, sender, step, *, event_time=_DEFAULT_EVENT_TIME, event_time_kind="synthetic_hour_boundary", event_time_mapping_id="step-1-at-anchor-v1"):
    if event_time is _DEFAULT_EVENT_TIME:
        event_time = (ANCHOR + timedelta(hours=step - 1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    return {
        "id_transaction": tx_id,
        "nameOrig": sender,
        "step": step,
        "event_time_utc": event_time,
        "event_time_kind": event_time_kind,
        "event_time_mapping_id": event_time_mapping_id,
    }


def _spark_r02_config():
    return R02SparkConfig(
        BurstRuleConfig(2, 2, 1, LateEventPolicy.DROP),
        RuleConfigurationStatus.SYNTHETIC_TEST_ONLY,
        "synthetic-r02-v1",
    )


def test_r01_r03_exact_decimal_results_and_unavailable_inputs(spark):
    schema = StructType([
        StructField("id_transaction", StringType(), False),
        StructField("type", StringType(), False),
        StructField("amount", DecimalType(38, 18), True),
        StructField("synthetic_pre_transaction_balance", DecimalType(38, 18), True),
    ])
    rows = [
        ("full", "PAYMENT", Decimal("10.25"), Decimal("10.25")),
        ("partial", "PAYMENT", Decimal("9.99"), Decimal("10.25")),
        ("zero", "PAYMENT", Decimal("0"), Decimal("0")),
        ("negative", "PAYMENT", Decimal("-0.01"), Decimal("1")),
        ("missing-balance", "PAYMENT", Decimal("1"), None),
        ("over", "PAYMENT", Decimal("11"), Decimal("10.25")),
        ("precision", "PAYMENT", Decimal("100.000000000000000001"), Decimal("100.000000000000000001")),
        ("missing-type-threshold", "CASH_IN", Decimal("50"), Decimal("50")),
        ("unsupported-type", "UNKNOWN", Decimal("1"), Decimal("1")),
    ]
    frame = spark.createDataFrame(rows, schema)
    enriched = add_r03_result(
        add_r01_result(
            frame,
            R01SparkConfig(
                "synthetic_pre_transaction_balance",
                RuleConfigurationStatus.SYNTHETIC_TEST_ONLY,
                "synthetic-r01-v1",
            ),
        ),
        R03SparkConfig(
            {"PAYMENT": Decimal("100.00")},
            RuleConfigurationStatus.SYNTHETIC_TEST_ONLY,
            "synthetic-r03-v1",
        ),
    )
    by_id = {row.id_transaction: row for row in enriched.collect()}
    assert by_id["full"].r01_available and by_id["full"].r01_matched is True
    assert by_id["partial"].r01_available and by_id["partial"].r01_matched is False
    assert by_id["zero"].r01_available and by_id["zero"].r01_matched is False
    assert not by_id["over"].r01_available and by_id["over"].r01_matched is None
    assert by_id["negative"].r01_reason_code == "invalid_amount"
    assert by_id["negative"].r03_reason_code == "invalid_amount"
    assert not by_id["missing-balance"].r01_available
    assert by_id["missing-balance"].r01_matched is None
    assert by_id["precision"].r03_matched is True
    assert by_id["partial"].r03_matched is False
    assert not by_id["missing-type-threshold"].r03_available
    assert by_id["missing-type-threshold"].r03_matched is None
    assert by_id["unsupported-type"].r03_reason_code == "unsupported_transaction_type"
    assert by_id["unsupported-type"].r03_matched is None
    assert by_id["full"].r03_evidence.amount == Decimal("10.25")

    pending = add_r01_result(frame)
    pending_row = pending.where("id_transaction = 'full'").first()
    assert pending_row.r01_available is False
    assert pending_row.r01_matched is None
    assert pending_row.r01_reason_code == "pre_transaction_balance_unavailable"


def test_r01_rejects_decimal_type_mismatch_and_adapter_config_types(spark):
    frame = spark.createDataFrame(
        [("tx", "PAYMENT", Decimal("1.00"), Decimal("1.000"))],
        "id_transaction string, type string, amount decimal(10,2), synthetic_balance decimal(10,3)",
    )
    balance_config = R01SparkConfig(
        "synthetic_balance",
        RuleConfigurationStatus.SYNTHETIC_TEST_ONLY,
        "synthetic-r01-v1",
    )
    with pytest.raises(ValueError, match="same DecimalType"):
        add_r01_result(frame, balance_config)
    with pytest.raises(ValueError, match="R01 Spark config"):
        add_r01_result(frame, object())
    with pytest.raises(ValueError, match="R03 Spark config"):
        add_r03_result(frame, object())

def test_spark_rules_reject_forbidden_outcome_fields(spark):
    frame = spark.createDataFrame(
        [("tx", "PAYMENT", Decimal("1.00"), True)],
        "id_transaction string, type string, amount decimal(8,2), isFraud boolean",
    )
    with pytest.raises(ValueError, match="prohibited"):
        add_r03_result(
            frame,
            R03SparkConfig(
                {"PAYMENT": Decimal("1.00")},
                RuleConfigurationStatus.SYNTHETIC_TEST_ONLY,
                "synthetic-r03-v1",
            ),
        )


def test_r02_static_aggregate_matches_reference_and_has_stable_window_id(spark):
    events = [
        _event("a-1", "C100", 1),
        _event("b-1", "C200", 1),
        _event("a-2", "C100", 2),
        _event("a-2", "C100", 2),
        _event("a-3", "C100", 3),
    ]
    schema = "id_transaction string, nameOrig string, step int, event_time_utc string, event_time_kind string, event_time_mapping_id string"
    frame = spark.createDataFrame(events, schema)
    config = _spark_r02_config()
    actual = build_r02_window_results(frame, config, step1_anchor_utc=ANCHOR).collect()
    expected = summarize_burst_windows(
        [
            # Same arrival order as the Spark input, so the reference watermark agrees.
            BurstEvent(event["id_transaction"], event["nameOrig"], event["step"])
            for event in events
        ],
        config.burst,
    )
    expected_values = []
    for item in expected:
        evidence = dict(item.evidence)
        start_step = int(evidence["window_start_step"])
        end_step = int(evidence["window_end_step_exclusive"])
        expected_values.append((
            evidence["sender_account"],
            int((ANCHOR + timedelta(hours=start_step - 1)).timestamp()),
            int((ANCHOR + timedelta(hours=end_step - 1)).timestamp()),
            int(evidence["unique_count_in_window"]),
            item.matched,
        ))
    actual_values = sorted((
        row.sender_account,
        int(row.window_start_utc.replace(tzinfo=timezone.utc).timestamp()),
        int(row.window_end_utc.replace(tzinfo=timezone.utc).timestamp()),
        row.unique_transaction_count,
        row.matched,
    ) for row in actual)
    assert actual_values == sorted(expected_values)
    c100_first = next(row for row in actual if row.sender_account == "C100"
                      and row.window_start_utc.hour == 0)
    expected_id = hashlib.sha256(
        f"R02|0.1.0|synthetic-r02-v1|C100|{int(c100_first.window_start_utc.replace(tzinfo=timezone.utc).timestamp())}|{int(c100_first.window_end_utc.replace(tzinfo=timezone.utc).timestamp())}".encode()
    ).hexdigest()
    assert c100_first.window_id == expected_id
    assert c100_first.id_transaction is None
    assert c100_first.result_grain == "sender_window"
    assert c100_first.contract_version == "t08-rules-0.1-draft"
    assert c100_first.event_time_mapping_id == "step-1-at-anchor-v1"


def test_r02_missing_synthetic_time_is_explicitly_unavailable(spark):
    rows = [
        {
            "id_transaction": "missing",
            "nameOrig": "C100",
            "step": 1,
            "event_time_utc": None,
            "event_time_kind": None,
            "event_time_mapping_id": None,
        },
        _event("mismatch", "C100", 1, event_time="2025-01-01T01:00:00Z"),
        _event("bad-mapping-id", "C100", 1, event_time_mapping_id="unknown"),
    ]
    frame = spark.createDataFrame(
        rows,
        "id_transaction string, nameOrig string, step int, event_time_utc string, event_time_kind string, event_time_mapping_id string",
    )
    unavailable = build_r02_unavailable_events(
        frame, _spark_r02_config(), step1_anchor_utc=ANCHOR
    ).collect()
    reasons = {row.id_transaction: row.reason_code for row in unavailable}
    assert reasons == {
        "missing": "synthetic_event_time_unavailable",
        "mismatch": "synthetic_event_time_mapping_mismatch",
        "bad-mapping-id": "unsupported_event_time_mapping",
    }
    unanchored = build_r02_unavailable_events(
        frame, _spark_r02_config(), step1_anchor_utc=None
    ).collect()
    unanchored_reasons = {row.id_transaction: row.reason_code for row in unanchored}
    assert unanchored_reasons["mismatch"] == "synthetic_event_time_anchor_unavailable"


def _write_batch(input_dir: Path, index: int, rows: list[dict]) -> None:
    path = input_dir / f"batch-{index:03}.json"
    path.write_text("\n".join(json.dumps(row) for row in rows) + "\n", encoding="utf-8")


def test_r02_streaming_watermark_duplicates_state_expiry_and_checkpoint_restart(spark, tmp_path):
    input_dir = tmp_path / "source"
    output_dir = tmp_path / "output"
    checkpoint = tmp_path / "checkpoint-r02"
    input_dir.mkdir()
    schema = "id_transaction string, nameOrig string, step int, event_time_utc string, event_time_kind string, event_time_mapping_id string"

    def start_query():
        source = (
            spark.readStream.schema(schema)
            .option("maxFilesPerTrigger", 1)
            .json(str(input_dir))
        )
        windows = build_r02_window_results(
            source, _spark_r02_config(), step1_anchor_utc=ANCHOR
        )
        return (
            windows.writeStream.outputMode("append")
            .format("json")
            .option("path", str(output_dir))
            .option("checkpointLocation", str(checkpoint))
            .trigger(processingTime="100 milliseconds")
            .start()
        )

    query = start_query()
    _write_batch(input_dir, 1, [
        _event("tx-1", "C100", 1),
        _event("tx-2", "C100", 2),
        _event("tx-2", "C100", 2),
        _event("other-sender", "C200", 1),
    ])
    query.processAllAvailable()
    _write_batch(input_dir, 2, [_event("late-within-delay", "C100", 1)])
    query.processAllAvailable()
    _write_batch(input_dir, 3, [_event("advance-5", "C100", 5)])
    query.processAllAvailable()
    _write_batch(input_dir, 4, [_event("advance-6", "C100", 6)])
    query.processAllAvailable()
    first_progress = list(query.recentProgress)
    query.stop()

    first_output = spark.read.schema(
        build_r02_window_results(
            spark.createDataFrame([], schema), _spark_r02_config(), step1_anchor_utc=ANCHOR
        ).schema
    ).json(str(output_dir)).collect()
    first_window = [
        row for row in first_output
        if row.sender_account == "C100" and row.window_start_utc.hour == 0
    ]
    assert len(first_window) == 1
    assert first_window[0].unique_transaction_count == 3
    assert first_window[0].matched is True
    assert any(
        int(state.get("numRowsRemoved", 0)) > 0
        for progress in first_progress
        for state in progress.get("stateOperators", [])
    )

    restarted = start_query()
    _write_batch(input_dir, 5, [_event("restart-7", "C100", 7)])
    restarted.processAllAvailable()
    _write_batch(input_dir, 6, [_event("restart-8", "C100", 8)])
    restarted.processAllAvailable()
    _write_batch(input_dir, 7, [_event("restart-10", "C200", 10)])
    restarted.processAllAvailable()
    _write_batch(input_dir, 8, [_event("restart-11", "C200", 11)])
    restarted.processAllAvailable()
    _write_batch(input_dir, 9, [_event("restart-12", "C200", 12)])
    restarted.processAllAvailable()
    restarted.stop()

    final_output = spark.read.schema(
        build_r02_window_results(
            spark.createDataFrame([], schema), _spark_r02_config(), step1_anchor_utc=ANCHOR
        ).schema
    ).json(str(output_dir)).collect()
    window_ids = [row.window_id for row in final_output]
    assert len(window_ids) == len(set(window_ids))
    assert sum(
        row.sender_account == "C100" and row.window_start_utc.hour == 0
        for row in final_output
    ) == 1
    restarted_window = [
        row for row in final_output
        if row.sender_account == "C100" and row.window_start_utc.hour == 6
    ]
    assert len(restarted_window) == 1
    assert restarted_window[0].unique_transaction_count == 2
    assert restarted_window[0].matched is True
