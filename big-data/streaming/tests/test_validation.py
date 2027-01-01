import copy
import json
from datetime import datetime, timezone
from pathlib import Path
import sys

import pytest

pytest.importorskip("pyspark")

sys.path.insert(0, str(Path(__file__).resolve().parent))
from fraudguard_t07_test_support import build_producer_event
from streaming.validation import inspect_payload


@pytest.fixture
def producer_event():
    return build_producer_event()


@pytest.fixture
def producer_payload(producer_event):
    return json.dumps(producer_event, separators=(",", ":")).encode("utf-8")


def _codes(payload, key=b"C100", anchor=None):
    result, _, _ = inspect_payload(payload, key, anchor)
    return result


def test_real_t06_event_builder_matches_t07_contract(producer_event, producer_payload):
    reasons, version, transaction_id = inspect_payload(
        producer_payload,
        b"C100",
        datetime(2025, 1, 1, tzinfo=timezone.utc),
    )
    assert reasons == []
    assert version == "0.2-draft"
    assert transaction_id == producer_event["id_transaction"]


@pytest.mark.parametrize("payload", [b"{bad json", b"\xff\xfe", b"null", b"NaN"])
def test_malformed_json_is_rejected(payload):
    assert _codes(payload) == ["malformed_json"]


def test_duplicate_json_keys_are_rejected(producer_payload):
    text = producer_payload.decode("utf-8")
    duplicated = text[:-1] + ',"step":1}'
    assert "malformed_json" in _codes(duplicated.encode(), b"C100")


def test_missing_required_fields_are_rejected(producer_event):
    event = dict(producer_event)
    del event["nameDest"]
    assert "missing_required_field" in _codes(json.dumps(event), b"C100")


@pytest.mark.parametrize(
    ("field", "value", "reason"),
    [
        ("step", "1", "invalid_step"),
        ("source_row_number", True, "invalid_source_metadata"),
        ("amount", 10.25, "invalid_amount"),
        ("nameOrig", 100, "missing_account"),
    ],
)
def test_incorrect_field_types_are_rejected(producer_event, field, value, reason):
    event = copy.deepcopy(producer_event)
    event[field] = value
    assert reason in _codes(json.dumps(event), b"C100")


def test_unsupported_contract_version_is_rejected(producer_event):
    event = dict(producer_event, contract_version="99")
    assert "unsupported_contract_version" in _codes(json.dumps(event), b"C100")


@pytest.mark.parametrize(
    ("amount", "valid"),
    [
        ("0", True),
        ("99999999999999999999.999999999999999999", True),
        ("10.2500000000000000000", True),
        ("100000000000000000000", False),
        ("0.0000000000000000001", False),
        ("-0.01", False),
        ("NaN", False),
        ("1e3", False),
    ],
)
def test_decimal_precision_and_invalid_amounts(producer_event, amount, valid):
    event = dict(producer_event, amount=amount)
    reasons = _codes(json.dumps(event), b"C100")
    assert ("invalid_amount" not in reasons) is valid


@pytest.mark.parametrize("transaction_type", ["CASH_IN", "CASH_OUT", "DEBIT", "PAYMENT", "TRANSFER"])
def test_documented_paysim_transaction_types_are_supported(producer_event, transaction_type):
    event = dict(producer_event, type=transaction_type)
    assert "invalid_transaction_type" not in _codes(json.dumps(event), b"C100")


def test_unsupported_transaction_type_and_invalid_step_are_rejected(producer_event):
    event = dict(producer_event, type="UNKNOWN", step=0)
    reasons = _codes(json.dumps(event), b"C100")
    assert "invalid_transaction_type" in reasons
    assert "invalid_step" in reasons


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("producer_sent_at_utc", "2025-01-01T00:00:00+00:00"),
        ("producer_sent_at_utc", "not-a-time"),
        ("event_time_utc", "2025-01-01T00:00:00+00:00"),
        ("event_time_mapping_id", "unknown-mapping"),
    ],
)
def test_invalid_timestamps_and_mapping_are_rejected(producer_event, field, value):
    event = dict(producer_event, **{field: value})
    reasons = _codes(
        json.dumps(event),
        b"C100",
        datetime(2025, 1, 1, tzinfo=timezone.utc),
    )
    assert "invalid_event_time_mapping" in reasons or "invalid_producer_timestamp" in reasons


@pytest.mark.parametrize(
    "field",
    [
        "isFraud",
        "isFlaggedFraud",
        "newbalanceOrig",
        "newbalanceDest",
        "oldbalanceOrg",
        "oldbalanceDest",
    ],
)
def test_forbidden_inference_fields_are_rejected(producer_event, field):
    event = dict(producer_event, **{field: "0"})
    assert "prohibited_field" in _codes(json.dumps(event), b"C100")


def test_unknown_fields_cannot_be_silently_projected_away(producer_event):
    event = dict(producer_event, surprise_feature=1)
    assert "unexpected_field" in _codes(json.dumps(event), b"C100")


def test_transaction_identity_is_checked_against_source_metadata(producer_event):
    event = dict(producer_event, id_transaction="ps1:" + "0" * 64)
    assert "invalid_transaction_id" in _codes(json.dumps(event), b"C100")


def test_kafka_key_must_match_sender_account(producer_payload):
    assert "sender_key_mismatch" in _codes(producer_payload, b"C999")


def test_event_time_mapping_is_checked_when_anchor_is_configured(producer_event):
    reasons = _codes(
        json.dumps(producer_event),
        b"C100",
        datetime(2025, 1, 1, 1, tzinfo=timezone.utc),
    )
    assert "invalid_event_time_mapping" in reasons


def test_absent_synthetic_time_is_valid_without_anchor(producer_event):
    event = dict(
        producer_event,
        event_time_utc=None,
        event_time_mapping_id=None,
        event_time_kind=None,
    )
    assert _codes(json.dumps(event), b"C100") == []


@pytest.mark.parametrize(
    ("field", "value", "reason"),
    [
        ("source_row_number", 2**63, "invalid_source_metadata"),
        ("step", 2**31, "invalid_step"),
    ],
)
def test_integer_values_outside_spark_schema_bounds_are_rejected(producer_event, field, value, reason):
    event = dict(producer_event, **{field: value})
    assert reason in _codes(json.dumps(event), b"C100")


def test_deeply_nested_json_is_quarantinable_without_python_worker_error():
    payload = ("[" * 2000 + "0" + "]" * 2000).encode()
    assert _codes(payload) == ["malformed_json"]
