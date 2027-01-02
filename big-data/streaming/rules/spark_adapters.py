from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from enum import Enum

from pyspark.sql import Column, DataFrame, functions as F
from pyspark.sql.types import (
    BooleanType,
    DecimalType,
    IntegerType,
    LongType,
    StringType,
    TimestampType,
)

from .abnormal_amount import AbnormalAmountConfig, SUPPORTED_TRANSACTION_TYPES
from .transaction_burst import BurstRuleConfig, LateEventPolicy

R01_RULE_ID = "R01"
R01_RULE_VERSION = "0.1.0"
R03_RULE_ID = "R03"
R03_RULE_VERSION = "0.1.0"
R02_RULE_ID = "R02"
R02_RULE_VERSION = "0.1.0"
RULE_OUTPUT_CONTRACT_VERSION = "t08-rules-0.1-draft"


class RuleConfigurationStatus(str, Enum):
    PENDING = "pending"
    SYNTHETIC_TEST_ONLY = "synthetic_test_only"
    APPROVED = "approved"


@dataclass(frozen=True)
class R01SparkConfig:
    pre_transaction_balance_column: str | None = None
    status: RuleConfigurationStatus = RuleConfigurationStatus.PENDING
    configuration_version: str = "r01-unconfigured"
    approval_reference: str | None = None

    def __post_init__(self) -> None:
        _validate_configuration_status(
            self.status, self.configuration_version, self.approval_reference
        )
        if self.status is RuleConfigurationStatus.PENDING:
            if self.pre_transaction_balance_column is not None or self.approval_reference:
                raise ValueError("pending R01 config cannot contain a balance input or approval")
        elif (not isinstance(self.pre_transaction_balance_column, str)
              or not self.pre_transaction_balance_column.strip()):
            raise ValueError("enabled R01 config requires a pre-transaction balance column")


@dataclass(frozen=True)
class R03SparkConfig:
    thresholds_by_type: Mapping[str, Decimal] = field(default_factory=dict)
    status: RuleConfigurationStatus = RuleConfigurationStatus.PENDING
    configuration_version: str = "r03-unconfigured"
    approval_reference: str | None = None

    def __post_init__(self) -> None:
        _validate_configuration_status(
            self.status, self.configuration_version, self.approval_reference
        )
        normalized = AbnormalAmountConfig(self.thresholds_by_type)
        if self.status is RuleConfigurationStatus.PENDING:
            if normalized.thresholds_by_type or self.approval_reference:
                raise ValueError("pending R03 config cannot contain thresholds or approval")
        object.__setattr__(self, "thresholds_by_type", normalized.thresholds_by_type)


@dataclass(frozen=True)
class R02SparkConfig:
    burst: BurstRuleConfig | None = None
    status: RuleConfigurationStatus = RuleConfigurationStatus.PENDING
    configuration_version: str = "r02-unconfigured"
    approval_reference: str | None = None

    def __post_init__(self) -> None:
        _validate_configuration_status(
            self.status, self.configuration_version, self.approval_reference
        )
        if self.status is RuleConfigurationStatus.PENDING:
            if self.burst is not None or self.approval_reference:
                raise ValueError("pending R02 config cannot contain rule values or approval")
        elif not isinstance(self.burst, BurstRuleConfig):
            raise ValueError("enabled R02 config requires a complete burst configuration")


def _validate_configuration_status(
    status: RuleConfigurationStatus,
    configuration_version: str,
    approval_reference: str | None,
) -> None:
    if not isinstance(status, RuleConfigurationStatus):
        raise ValueError("configuration status must be explicit")
    if not isinstance(configuration_version, str) or not configuration_version.strip():
        raise ValueError("configuration version is required")
    if status is RuleConfigurationStatus.APPROVED:
        if not isinstance(approval_reference, str) or not approval_reference.strip():
            raise ValueError("approved rule config requires an approval reference")
    elif approval_reference is not None:
        raise ValueError("approval reference is only valid for approved configuration")


def window_start_offset_for_anchor(
    step1_anchor_utc: datetime, window_width_steps: int
) -> str:
    """Return Spark's epoch-relative startTime offset aligning window start to step 1."""
    if not isinstance(step1_anchor_utc, datetime):
        raise ValueError("step-1 anchor must be a datetime")
    if (step1_anchor_utc.tzinfo is None
            or step1_anchor_utc.utcoffset() != timedelta(0)):
        raise ValueError("step-1 anchor must be timezone-aware UTC")
    if (step1_anchor_utc.minute or step1_anchor_utc.second
            or step1_anchor_utc.microsecond):
        raise ValueError("step-1 anchor must be aligned to a UTC hour")
    if type(window_width_steps) is not int or window_width_steps < 1:
        raise ValueError("window width must be a positive integer step count")
    try:
        width = timedelta(hours=window_width_steps)
        offset = (step1_anchor_utc.astimezone(timezone.utc)
                  - datetime(1970, 1, 1, tzinfo=timezone.utc)) % width
    except OverflowError as exc:
        raise ValueError("window width is outside the supported duration range") from exc
    return f"{int(offset.total_seconds())} seconds"


_FORBIDDEN_OUTCOME_FIELDS = frozenset(
    {"isFraud", "isFlaggedFraud", "newbalanceOrig", "newbalanceDest"}
)
_PRE_TRANSACTION_CANDIDATES = frozenset({"oldbalanceOrg", "oldbalanceDest"})


def _check_inference_columns(
    frame: DataFrame, *, approved_balance_column: str | None = None
) -> None:
    names = set(frame.columns)
    forbidden = names & _FORBIDDEN_OUTCOME_FIELDS
    unapproved_balances = (names & _PRE_TRANSACTION_CANDIDATES) - {
        approved_balance_column
    }
    if forbidden or unapproved_balances:
        fields = sorted(forbidden | unapproved_balances)
        raise ValueError("rule input contains prohibited or unapproved fields: "
                         + ", ".join(fields))


def _require_column(frame: DataFrame, name: str, expected_type: type | tuple[type, ...]):
    if name not in frame.columns:
        raise ValueError(f"required rule input column is missing: {name}")
    field = frame.schema[name]
    if not isinstance(field.dataType, expected_type):
        raise ValueError(f"rule input {name} has unsupported type {field.dataType.simpleString()}")
    return field.dataType


def _decimal_fits_type(value: Decimal, data_type: DecimalType) -> bool:
    if not isinstance(value, Decimal) or not value.is_finite() or value < 0:
        return False
    parts = value.as_tuple()
    digits = list(parts.digits)
    exponent = parts.exponent
    while exponent < 0 and digits and digits[-1] == 0:
        digits.pop()
        exponent += 1
    scale = max(-exponent, 0)
    integral_digits = max(len(digits) + exponent, 0)
    required_precision = max(1, integral_digits) + scale
    return (scale <= data_type.scale
            and integral_digits <= data_type.precision - data_type.scale
            and required_precision <= data_type.precision)


def _attach_result(
    frame: DataFrame,
    prefix: str,
    rule_id: str,
    rule_version: str,
    configuration_version: str,
    configuration_status: RuleConfigurationStatus,
    available: Column,
    matched: Column,
    reason_code: Column,
    evidence: Column,
) -> DataFrame:
    return (
        frame.withColumn(f"{prefix}_rule_id", F.lit(rule_id))
        .withColumn(f"{prefix}_rule_version", F.lit(rule_version))
        .withColumn(f"{prefix}_contract_version", F.lit(RULE_OUTPUT_CONTRACT_VERSION))
        .withColumn(f"{prefix}_configuration_version", F.lit(configuration_version))
        .withColumn(f"{prefix}_configuration_status", F.lit(configuration_status.value))
        .withColumn(f"{prefix}_available", available.cast(BooleanType()))
        .withColumn(f"{prefix}_matched", matched.cast(BooleanType()))
        .withColumn(f"{prefix}_reason_code", reason_code.cast(StringType()))
        .withColumn(f"{prefix}_evidence", evidence)
    )


def add_r01_result(frame: DataFrame, config: R01SparkConfig | None = None) -> DataFrame:
    """Append R01 columns; pending balance semantics remain explicitly unavailable."""
    if config is None:
        config = R01SparkConfig()
    if not isinstance(config, R01SparkConfig):
        raise ValueError("R01 Spark config is required")
    approved_balance = (
        config.pre_transaction_balance_column
        if config.status is RuleConfigurationStatus.APPROVED else None
    )
    _check_inference_columns(frame, approved_balance_column=approved_balance)
    amount_type = _require_column(frame, "amount", DecimalType)
    amount = F.col("amount")

    can_evaluate = config.status is not RuleConfigurationStatus.PENDING
    if not can_evaluate:
        balance = F.lit(None).cast(amount_type)
        available = F.lit(False)
        matched = F.lit(None).cast(BooleanType())
        reason = F.lit("pre_transaction_balance_unavailable")
    else:
        balance_name = config.pre_transaction_balance_column
        balance_type = _require_column(frame, balance_name, DecimalType)
        if balance_type != amount_type:
            raise ValueError("R01 amount and pre-transaction balance must use the same DecimalType")
        balance = F.col(balance_name)
        if (config.status is RuleConfigurationStatus.APPROVED
                and balance_name in _PRE_TRANSACTION_CANDIDATES):
            _check_inference_columns(frame, approved_balance_column=balance_name)
        valid_amount = amount.isNotNull() & (amount >= F.lit(0).cast(amount_type))
        valid_balance = balance.isNotNull() & (balance >= F.lit(0).cast(balance_type))
        consistent = amount <= balance
        available = valid_amount & valid_balance & consistent
        matched = (
            F.when(~available, F.lit(None).cast(BooleanType()))
            .when(balance == F.lit(0).cast(balance_type), F.lit(False))
            .otherwise(amount == balance)
        )
        reason = (
            F.when(~valid_amount, F.lit("invalid_amount"))
            .when(~valid_balance, F.lit("pre_transaction_balance_unavailable"))
            .when(amount > balance, F.lit("amount_exceeds_pre_transaction_balance"))
            .when(balance == F.lit(0).cast(balance_type), F.lit("account_was_already_empty"))
            .when(amount == balance, F.lit("full_pre_transaction_balance_consumed"))
            .otherwise(F.lit("pre_transaction_balance_not_fully_consumed"))
        )
    evidence = F.struct(
        amount.alias("amount"),
        balance.alias("pre_transaction_balance"),
        F.lit("positive_balance_and_exact_decimal_equality").alias("comparison"),
    )
    return _attach_result(
        frame, "r01", R01_RULE_ID, R01_RULE_VERSION,
        config.configuration_version, config.status, available, matched, reason, evidence,
    )


def add_r03_result(frame: DataFrame, config: R03SparkConfig | None = None) -> DataFrame:
    """Append per-type R03 columns using exact Catalyst Decimal comparisons."""
    if config is None:
        config = R03SparkConfig()
    if not isinstance(config, R03SparkConfig):
        raise ValueError("R03 Spark config is required")
    _check_inference_columns(frame)
    amount_type = _require_column(frame, "amount", DecimalType)
    _require_column(frame, "type", StringType)
    amount = F.col("amount")
    transaction_type = F.col("type")

    for threshold in config.thresholds_by_type.values():
        if not _decimal_fits_type(threshold, amount_type):
            raise ValueError(
                "configured threshold cannot be represented exactly by the amount DecimalType"
            )

    threshold_expr: Column = F.lit(None).cast(amount_type)
    if config.status is not RuleConfigurationStatus.PENDING:
        for name, threshold in sorted(config.thresholds_by_type.items()):
            threshold_expr = F.when(
                transaction_type == F.lit(name),
                F.lit(str(threshold)).cast(amount_type),
            ).otherwise(threshold_expr)

    valid_amount = amount.isNotNull() & (amount >= F.lit(0).cast(amount_type))
    supported_type = transaction_type.isNotNull() & transaction_type.isin(
        *sorted(SUPPORTED_TRANSACTION_TYPES)
    )
    if config.status is RuleConfigurationStatus.PENDING:
        available = F.lit(False)
        matched = F.lit(None).cast(BooleanType())
        reason = F.lit("threshold_configuration_not_approved")
    else:
        available = valid_amount & supported_type & threshold_expr.isNotNull()
        matched = F.when(available, amount > threshold_expr).otherwise(
            F.lit(None).cast(BooleanType())
        )
        reason = (
            F.when(~valid_amount, F.lit("invalid_amount"))
            .when(~supported_type, F.lit("unsupported_transaction_type"))
            .when(threshold_expr.isNull(), F.lit("threshold_not_configured"))
            .when(amount > threshold_expr, F.lit("amount_exceeds_type_threshold"))
            .otherwise(F.lit("amount_at_or_below_type_threshold"))
        )
    evidence = F.struct(
        amount.alias("amount"),
        threshold_expr.alias("threshold"),
        transaction_type.alias("transaction_type"),
        F.lit("strictly_greater_than").alias("comparison"),
    )
    return _attach_result(
        frame, "r03", R03_RULE_ID, R03_RULE_VERSION,
        config.configuration_version, config.status, available, matched, reason, evidence,
    )


def _r02_mapping_columns(
    frame: DataFrame, step1_anchor_utc: datetime | None
) -> tuple[DataFrame, Column, Column]:
    session_timezone = frame.sparkSession.conf.get("spark.sql.session.timeZone", "")
    if session_timezone.upper() not in {"UTC", "ETC/UTC"}:
        raise ValueError("R02 event-time processing requires Spark SQL session timezone UTC")
    if step1_anchor_utc is not None:
        if not isinstance(step1_anchor_utc, datetime):
            raise ValueError("step-1 anchor must be a datetime")
        if (step1_anchor_utc.tzinfo is None
                or step1_anchor_utc.utcoffset() != timedelta(0)):
            raise ValueError("step-1 anchor must be timezone-aware UTC")
        if (step1_anchor_utc.minute or step1_anchor_utc.second
                or step1_anchor_utc.microsecond):
            raise ValueError("step-1 anchor must be aligned to a UTC hour")
    _check_inference_columns(frame)
    _require_column(frame, "id_transaction", StringType)
    _require_column(frame, "nameOrig", StringType)
    _require_column(frame, "step", (IntegerType, LongType))
    _require_column(frame, "event_time_utc", (StringType, TimestampType))
    _require_column(frame, "event_time_kind", StringType)
    _require_column(frame, "event_time_mapping_id", StringType)

    timestamp_name = "_fraudguard_r02_event_time"
    if timestamp_name in frame.columns:
        raise ValueError(f"reserved internal column already exists: {timestamp_name}")
    source_time = F.col("event_time_utc")
    parsed_time = F.to_timestamp(source_time) if isinstance(
        frame.schema["event_time_utc"].dataType, StringType
    ) else source_time
    with_time = frame.withColumn(timestamp_name, parsed_time)
    if step1_anchor_utc is None:
        mapping_valid = F.lit(False)
    else:
        anchor_seconds = int(step1_anchor_utc.astimezone(timezone.utc).timestamp())
        expected_seconds = (
            F.lit(anchor_seconds)
            + (F.col("step").cast(LongType()) - F.lit(1).cast(LongType())) * F.lit(3600)
        )
        mapping_valid = (
            F.col(timestamp_name).isNotNull()
            & (F.col("event_time_kind") == F.lit("synthetic_hour_boundary"))
            & (F.col("event_time_mapping_id") == F.lit("step-1-at-anchor-v1"))
            & F.col("step").isNotNull()
            & (F.col("step") >= F.lit(1))
            & (F.unix_timestamp(F.col(timestamp_name)) == expected_seconds)
            & (F.date_format(F.col(timestamp_name), "SSSSSS") == F.lit("000000"))
        )
    mapping_valid = F.coalesce(mapping_valid, F.lit(False))
    return with_time, F.col(timestamp_name), mapping_valid


def _r02_base_columns(frame: DataFrame) -> tuple[Column, Column, Column, Column]:
    id_valid = F.col("id_transaction").isNotNull() & (F.length(F.trim(F.col("id_transaction"))) > 0)
    sender_valid = F.col("nameOrig").isNotNull() & (F.length(F.trim(F.col("nameOrig"))) > 0)
    step_valid = F.col("step").isNotNull() & (F.col("step") >= F.lit(1))
    return id_valid, sender_valid, step_valid, id_valid & sender_valid & step_valid


def _r02_evidence(
    *,
    count: Column,
    threshold: Column,
    width: Column,
    sender: Column,
    step: Column,
    event_time: Column,
    mapping_status: Column,
) -> Column:
    return F.struct(
        count.cast(LongType()).alias("unique_count_in_window"),
        threshold.cast(LongType()).alias("count_threshold"),
        width.cast(IntegerType()).alias("window_width_steps"),
        sender.cast(StringType()).alias("sender_account"),
        step.cast(IntegerType()).alias("step"),
        event_time.cast(StringType()).alias("event_time_utc"),
        F.lit("synthetic_hour_boundary").alias("event_time_kind"),
        mapping_status.cast(StringType()).alias("mapping_status"),
    )


def build_r02_unavailable_events(
    frame: DataFrame,
    config: R02SparkConfig | None = None,
    *,
    step1_anchor_utc: datetime | None = None,
) -> DataFrame:
    """Return transaction-grain unavailable results for unconfigured/unmappable rows."""
    if config is None:
        config = R02SparkConfig()
    if not isinstance(config, R02SparkConfig):
        raise ValueError("R02 Spark config is required")
    checked, _, mapping_valid = _r02_mapping_columns(frame, step1_anchor_utc)
    id_valid, sender_valid, step_valid, base_valid = _r02_base_columns(checked)
    if config.status is RuleConfigurationStatus.PENDING:
        reason = F.lit("rule_configuration_not_approved")
        unavailable = F.lit(True)
        threshold = F.lit(None).cast(LongType())
        width = F.lit(None).cast(IntegerType())
    else:
        if config.burst.late_event_policy is not LateEventPolicy.DROP:
            raise ValueError(
                "Spark window aggregation supports late-event DROP only; "
                "REPORT_UNAVAILABLE needs a separate late-event stage"
            )
        unavailable = ~(base_valid & mapping_valid)
        reason = (
                F.when(~id_valid, F.lit("invalid_transaction_id"))
                .when(~sender_valid, F.lit("missing_sender_account"))
                .when(~step_valid, F.lit("invalid_step"))
                .when(F.col("event_time_utc").isNull(), F.lit("synthetic_event_time_unavailable"))
                .when(F.col("event_time_kind") != F.lit("synthetic_hour_boundary"),
                      F.lit("unsupported_event_time_kind"))
                .when(F.coalesce(F.col("event_time_mapping_id") != F.lit("step-1-at-anchor-v1"), F.lit(True)),
                      F.lit("unsupported_event_time_mapping"))
                .when(F.lit(step1_anchor_utc is None),
                      F.lit("synthetic_event_time_anchor_unavailable"))
                .otherwise(F.lit("synthetic_event_time_mapping_mismatch"))
            )
        threshold = F.lit(config.burst.count_threshold if config.burst else None).cast(LongType())
        width = F.lit(config.burst.window_width_steps if config.burst else None).cast(IntegerType())
    return (
        checked.where(unavailable)
        .select(
            F.lit(RULE_OUTPUT_CONTRACT_VERSION).alias("contract_version"),
            F.lit(R02_RULE_ID).alias("rule_id"),
            F.lit(R02_RULE_VERSION).alias("rule_version"),
            F.lit(config.configuration_version).alias("configuration_version"),
            F.lit(config.status.value).alias("configuration_status"),
            F.lit("transaction_unavailable").alias("result_grain"),
            F.lit(None).cast(StringType()).alias("window_id"),
            F.col("id_transaction"),
            F.col("nameOrig").alias("sender_account"),
            F.col("step"),
            F.col("event_time_utc").cast(StringType()).alias("event_time_utc"),
            F.col("event_time_mapping_id").alias("event_time_mapping_id"),
            F.lit(step1_anchor_utc).cast(TimestampType()).alias("event_time_anchor_utc"),
            F.lit(None).cast(TimestampType()).alias("window_start_utc"),
            F.lit(None).cast(TimestampType()).alias("window_end_utc"),
            F.lit(None).cast(LongType()).alias("unique_transaction_count"),
            F.lit(False).alias("available"),
            F.lit(None).cast(BooleanType()).alias("matched"),
            reason.cast(StringType()).alias("reason_code"),
            _r02_evidence(
                count=F.lit(None), threshold=threshold, width=width,
                sender=F.col("nameOrig"), step=F.col("step"),
                event_time=F.col("event_time_utc"), mapping_status=reason,
            ).alias("evidence"),
            F.current_timestamp().alias("processed_at_utc"),
        )
    )


def build_r02_window_results(
    frame: DataFrame,
    config: R02SparkConfig,
    *,
    step1_anchor_utc: datetime,
) -> DataFrame:
    """Build finalized sender-window aggregates for Spark 3.5.5 append mode.

    The DataFrame is deliberately window-grain, not a per-transaction decision.
    Call ``build_r02_unavailable_events`` on the same input to retain rows without
    the approved synthetic hour mapping. Native Spark watermark aggregation only
    supports the DROP late-event policy in this adapter.
    """
    if not isinstance(config, R02SparkConfig):
        raise ValueError("R02 Spark config is required")
    if config.status is RuleConfigurationStatus.PENDING or config.burst is None:
        raise ValueError("R02 is unavailable until a complete config is approved or synthetic")
    if config.burst.late_event_policy is not LateEventPolicy.DROP:
        raise ValueError(
            "Spark window aggregation supports late-event DROP only; "
            "REPORT_UNAVAILABLE needs a separate late-event stage"
        )
    if not isinstance(step1_anchor_utc, datetime):
        raise ValueError("step-1 UTC anchor is required")
    checked, event_time, mapping_valid = _r02_mapping_columns(frame, step1_anchor_utc)
    _, _, _, base_valid = _r02_base_columns(checked)
    eligible = checked.where(mapping_valid & base_valid)

    burst = config.burst
    width_text = f"{burst.window_width_steps} hours"
    watermark_text = f"{burst.watermark_delay_steps} hours"
    start_offset = window_start_offset_for_anchor(
        step1_anchor_utc, burst.window_width_steps
    )
    if eligible.isStreaming:
        deduplicated = (
            eligible.withWatermark("_fraudguard_r02_event_time", watermark_text)
            .dropDuplicatesWithinWatermark(["id_transaction"])
        )
    else:
        deduplicated = eligible.dropDuplicates(["id_transaction"])

    grouped = (
        deduplicated.groupBy(
            F.col("nameOrig").alias("sender_account"),
            F.window(
                event_time,
                width_text,
                startTime=start_offset,
            ).alias("_fraudguard_r02_window"),
        )
        .agg(F.count(F.lit(1)).cast(LongType()).alias("unique_transaction_count"))
    )
    start = F.col("_fraudguard_r02_window.start")
    end = F.col("_fraudguard_r02_window.end")
    count = F.col("unique_transaction_count")
    matched = count >= F.lit(burst.count_threshold).cast(LongType())
    window_id = F.sha2(
        F.concat_ws(
            "|",
            F.lit(R02_RULE_ID),
            F.lit(R02_RULE_VERSION),
            F.lit(config.configuration_version),
            F.col("sender_account"),
            F.unix_timestamp(start).cast(StringType()),
            F.unix_timestamp(end).cast(StringType()),
        ),
        256,
    )
    evidence = _r02_evidence(
        count=count,
        threshold=F.lit(burst.count_threshold),
        width=F.lit(burst.window_width_steps),
        sender=F.col("sender_account"),
        step=F.lit(None).cast(IntegerType()),
        event_time=F.lit(None).cast(StringType()),
        mapping_status=F.lit("valid"),
    )
    return grouped.select(
        F.lit(RULE_OUTPUT_CONTRACT_VERSION).alias("contract_version"),
        F.lit(R02_RULE_ID).alias("rule_id"),
        F.lit(R02_RULE_VERSION).alias("rule_version"),
        F.lit(config.configuration_version).alias("configuration_version"),
        F.lit(config.status.value).alias("configuration_status"),
        F.lit("sender_window").alias("result_grain"),
        window_id.alias("window_id"),
        F.lit(None).cast(StringType()).alias("id_transaction"),
        F.col("sender_account"),
        F.lit(None).cast(IntegerType()).alias("step"),
        F.lit(None).cast(StringType()).alias("event_time_utc"),
        F.lit("step-1-at-anchor-v1").alias("event_time_mapping_id"),
        F.lit(step1_anchor_utc).cast(TimestampType()).alias("event_time_anchor_utc"),
        start.alias("window_start_utc"),
        end.alias("window_end_utc"),
        count.alias("unique_transaction_count"),
        F.lit(True).alias("available"),
        matched.alias("matched"),
        F.when(matched, F.lit("burst_threshold_met"))
        .otherwise(F.lit("burst_threshold_not_met")).alias("reason_code"),
        evidence.alias("evidence"),
        F.current_timestamp().alias("processed_at_utc"),
    )
