from __future__ import annotations

import json
import re
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from typing import Any

from pyspark.sql import Column, DataFrame, functions as F
from pyspark.sql.types import DecimalType

from producer.identity import make_transaction_id

from . import CONTRACT_VERSION
from .schema import EVENT_SCHEMA, VALIDATION_RESULT_SCHEMA


PAYSIM_TYPES = frozenset({"CASH_IN", "CASH_OUT", "DEBIT", "PAYMENT", "TRANSFER"})
FORBIDDEN_FIELDS = frozenset(
    {
        "isFraud",
        "isFlaggedFraud",
        "newbalanceOrig",
        "newbalanceDest",
        "oldbalanceOrg",
        "oldbalanceDest",
    }
)
REQUIRED_FIELDS = frozenset(field.name for field in EVENT_SCHEMA.fields)
TRANSACTION_ID_PATTERN = re.compile(r"^ps1:[0-9a-f]{64}$")
FINGERPRINT_PATTERN = re.compile(r"^sha256:[0-9a-f]{64}$")
TIMESTAMP_PATTERN = re.compile(
    r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?Z$"
)
AMOUNT_PATTERN = re.compile(r"^-?\d+(?:\.\d+)?$")
MONEY_TYPE = DecimalType(38, 18)


class _DuplicateJsonKey(ValueError):
    pass


def _object_without_duplicate_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    value: dict[str, Any] = {}
    for key, item in pairs:
        if key in value:
            raise _DuplicateJsonKey(key)
        value[key] = item
    return value


def _reject_non_json_number(value: str) -> None:
    raise ValueError(f"non-JSON numeric constant: {value}")


def _is_utc_timestamp(value: Any) -> bool:
    if not isinstance(value, str) or not TIMESTAMP_PATTERN.fullmatch(value):
        return False
    try:
        parsed = datetime.fromisoformat(value[:-1] + "+00:00")
    except ValueError:
        return False
    return parsed.utcoffset() == timedelta(0)


def _decimal_fits_money_type(value: Any) -> bool:
    if not isinstance(value, str) or not AMOUNT_PATTERN.fullmatch(value):
        return False
    try:
        amount = Decimal(value)
    except InvalidOperation:
        return False
    if not amount.is_finite() or amount < 0:
        return False

    parts = amount.as_tuple()
    digits = list(parts.digits)
    exponent = parts.exponent
    while exponent < 0 and digits and digits[-1] == 0:
        digits.pop()
        exponent += 1
    scale = max(-exponent, 0)
    integral_digits = max(len(digits) + exponent, 0)
    return scale <= 18 and integral_digits <= 20 and scale + integral_digits <= 38


def _as_bytes(value: Any) -> bytes | None:
    if value is None:
        return None
    if isinstance(value, bytes):
        return value
    if isinstance(value, bytearray):
        return bytes(value)
    if isinstance(value, str):
        return value.encode("utf-8")
    return None


def inspect_payload(
    payload: Any,
    kafka_key: Any,
    event_time_anchor: datetime | None = None,
) -> tuple[list[str], str | None, str | None]:
    """Return safe rejection codes and recoverable version/identity metadata."""
    reason_codes: list[str] = []

    def reject(code: str) -> None:
        if code not in reason_codes:
            reason_codes.append(code)

    raw = _as_bytes(payload)
    if raw is None:
        return ["malformed_json"], None, None
    try:
        text = raw.decode("utf-8", errors="strict")
        event = json.loads(
            text,
            object_pairs_hook=_object_without_duplicate_keys,
            parse_constant=_reject_non_json_number,
        )
    except (UnicodeDecodeError, json.JSONDecodeError, _DuplicateJsonKey, ValueError, RecursionError):
        return ["malformed_json"], None, None
    if not isinstance(event, dict):
        return ["malformed_json"], None, None

    version = event.get("contract_version")
    source_contract_version = (
        version[:64] if isinstance(version, str) and version else None
    )
    transaction_id = event.get("id_transaction")
    safe_transaction_id = (
        transaction_id
        if isinstance(transaction_id, str)
        and TRANSACTION_ID_PATTERN.fullmatch(transaction_id)
        else None
    )

    if REQUIRED_FIELDS - event.keys():
        reject("missing_required_field")
    if FORBIDDEN_FIELDS.intersection(event):
        reject("prohibited_field")
    if event.keys() - REQUIRED_FIELDS - FORBIDDEN_FIELDS:
        reject("unexpected_field")
    if version != CONTRACT_VERSION:
        reject("unsupported_contract_version")

    fingerprint = event.get("dataset_fingerprint")
    row_number = event.get("source_row_number")
    valid_row_number = (
        isinstance(row_number, int)
        and not isinstance(row_number, bool)
        and 1 <= row_number <= 2**63 - 1
    )
    valid_fingerprint = isinstance(fingerprint, str) and FINGERPRINT_PATTERN.fullmatch(fingerprint)
    if not valid_fingerprint or not valid_row_number:
        reject("invalid_source_metadata")
    elif safe_transaction_id is None or make_transaction_id(fingerprint, row_number) != transaction_id:
        reject("invalid_transaction_id")

    step = event.get("step")
    valid_step = (
        isinstance(step, int)
        and not isinstance(step, bool)
        and 1 <= step <= 2**31 - 1
    )
    if not valid_step:
        reject("invalid_step")

    transaction_type = event.get("type")
    if not isinstance(transaction_type, str) or transaction_type not in PAYSIM_TYPES:
        reject("invalid_transaction_type")

    if not _decimal_fits_money_type(event.get("amount")):
        reject("invalid_amount")

    sender = event.get("nameOrig")
    recipient = event.get("nameDest")
    if not isinstance(sender, str) or not sender.strip() or not isinstance(recipient, str) or not recipient.strip():
        reject("missing_account")
    key = _as_bytes(kafka_key)
    if key is None or not isinstance(sender, str) or key.decode("utf-8", errors="replace") != sender:
        reject("sender_key_mismatch")

    if not _is_utc_timestamp(event.get("producer_sent_at_utc")):
        reject("invalid_producer_timestamp")

    event_time = event.get("event_time_utc")
    mapping_id = event.get("event_time_mapping_id")
    event_time_kind = event.get("event_time_kind")
    time_values = (event_time, mapping_id, event_time_kind)
    if all(value is None for value in time_values):
        if event_time_anchor is not None:
            reject("invalid_event_time_mapping")
    elif (
        not _is_utc_timestamp(event_time)
        or mapping_id != "step-1-at-anchor-v1"
        or event_time_kind != "synthetic_hour_boundary"
        or not valid_step
    ):
        reject("invalid_event_time_mapping")
    elif event_time_anchor is not None:
        try:
            expected = event_time_anchor.astimezone(timezone.utc) + timedelta(hours=step - 1)
        except OverflowError:
            reject("invalid_event_time_mapping")
        else:
            expected_text = expected.isoformat(timespec="seconds").replace("+00:00", "Z")
            if event_time != expected_text:
                reject("invalid_event_time_mapping")

    return reason_codes, source_contract_version, safe_transaction_id


def classify_messages(
    source: DataFrame,
    event_time_anchor: datetime | None = None,
) -> tuple[DataFrame, DataFrame]:
    """Apply strict payload validation and return label-free valid/quarantine rows."""
    required_source_columns = {
        "key",
        "value",
        "topic",
        "partition",
        "offset",
        "timestamp",
        "timestampType",
    }
    if event_time_anchor is not None:
        if event_time_anchor.tzinfo is None or event_time_anchor.utcoffset() != timedelta(0):
            raise ValueError("event-time anchor must be timezone-aware UTC")
        if event_time_anchor.minute or event_time_anchor.second or event_time_anchor.microsecond:
            raise ValueError("event-time anchor must align to an hour boundary")

    missing_source_columns = required_source_columns - set(source.columns)
    if missing_source_columns:
        raise ValueError(
            "Kafka source is missing required metadata columns: "
            + ", ".join(sorted(missing_source_columns))
        )

    inspect_udf = F.udf(
        lambda value, key: inspect_payload(value, key, event_time_anchor),
        VALIDATION_RESULT_SCHEMA,
    )
    checked = (
        source.withColumn("_fg_validation", inspect_udf(F.col("value"), F.col("key")))
        .withColumn("_fg_event", F.from_json(F.col("value").cast("string"), EVENT_SCHEMA))
    )
    valid = checked.where(F.size(F.col("_fg_validation.reason_codes")) == 0)
    valid_columns: list[Column] = []
    for field in EVENT_SCHEMA.fields:
        event_column = F.col(f"_fg_event.{field.name}")
        if field.name == "amount":
            event_column = event_column.cast(MONEY_TYPE)
        valid_columns.append(event_column.alias(field.name))
    valid_columns.extend(
        [
            F.col("topic").alias("kafka_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.date_format(
                F.col("timestamp"), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"
            ).alias("kafka_record_timestamp_utc"),
            F.col("timestampType").alias("kafka_timestamp_type"),
            F.col("key").cast("string").alias("kafka_key"),
            F.date_format(
                F.current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"
            ).alias("processed_at_utc"),
        ]
    )
    valid_rows = valid.select(*valid_columns)

    invalid = checked.where(F.size(F.col("_fg_validation.reason_codes")) > 0)
    reason_codes = F.col("_fg_validation.reason_codes")
    quarantine_id = F.concat(
        F.lit("q1:"),
        F.sha2(
            F.concat_ws(
                ":",
                F.col("topic"),
                F.col("partition").cast("string"),
                F.col("offset").cast("string"),
            ),
            256,
        ),
    )
    payload_bytes = F.length(F.coalesce(F.col("value"), F.lit("").cast("binary")))
    payload_sha256 = F.sha2(F.coalesce(F.col("value"), F.lit("").cast("binary")), 256)
    invalid_rows = invalid.select(
        F.lit(CONTRACT_VERSION).alias("contract_version"),
        quarantine_id.alias("quarantine_id"),
        F.col("topic").alias("source_topic"),
        F.col("partition").alias("source_partition"),
        F.col("offset").alias("source_offset"),
        F.date_format(
            F.col("timestamp"), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"
        ).alias("kafka_record_timestamp_utc"),
        F.col("_fg_validation.safe_transaction_id").alias("id_transaction"),
        F.col("_fg_validation.source_contract_version").alias("source_contract_version"),
        F.element_at(reason_codes, 1).alias("error_code"),
        F.concat(F.lit("reasons="), F.array_join(reason_codes, ",")).alias(
            "error_detail"
        ),
        payload_sha256.alias("raw_value_sha256"),
        payload_bytes.cast("long").alias("raw_value_bytes"),
        F.lit(None).cast("string").alias("sanitized_value"),
        F.concat(
            F.lit("payload_bytes="), payload_bytes.cast("string")
        ).alias("diagnostic_context"),
        F.date_format(
            F.current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"
        ).alias("quarantined_at_utc"),
    )
    return valid_rows, invalid_rows
