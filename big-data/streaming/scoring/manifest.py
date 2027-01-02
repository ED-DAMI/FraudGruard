from __future__ import annotations

import hashlib
import json
import math
import re
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from typing import Any, Mapping

MANIFEST_VERSION = "1.0-draft"
FORBIDDEN_FIELDS = frozenset({"isFraud", "isFlaggedFraud", "newbalanceOrig", "newbalanceDest"})
SCORE_SEMANTICS = frozenset({"raw_score", "raw_margin", "uncalibrated_probability", "calibrated_probability"})


class ContractError(ValueError):
    pass


@dataclass(frozen=True)
class FeatureSpec:
    name: str
    data_type: str
    nullable: bool = False
    decision_timing: str = "pending"
    approval_reference: str | None = None

    def __post_init__(self) -> None:
        if not self.name or self.name in FORBIDDEN_FIELDS:
            raise ContractError("empty or forbidden feature name")
        if self.data_type not in {"string", "integer", "decimal", "boolean", "timestamp_utc"}:
            raise ContractError("unsupported feature data type")
        if self.decision_timing not in {"pre_transaction", "pending", "post_transaction"}:
            raise ContractError("unsupported feature timing")
        if type(self.nullable) is not bool:
            raise ContractError("nullable must be boolean")

    def to_record(self) -> dict[str, Any]:
        return {
            "name": self.name, "data_type": self.data_type, "nullable": self.nullable,
            "decision_timing": self.decision_timing, "approval_reference": self.approval_reference,
        }


@dataclass(frozen=True)
class ModelManifest:
    status: str = "pending"
    model_id: str | None = None
    model_version: str | None = None
    artifact_uri: str | None = None
    artifact_format: str | None = None
    artifact_sha256: str | None = None
    spark_version: str | None = None
    feature_schema_version: str | None = None
    features: tuple[FeatureSpec, ...] = ()
    preprocessing_pipeline: tuple[str, ...] = ()
    missing_value_policy: str | None = None
    label_mapping: tuple[tuple[int, str], ...] = ()
    positive_class_index: int | None = None
    prediction_column: str | None = None
    score_column: str | None = None
    score_output_kind: str | None = None
    score_semantics: str | None = None
    calibration_method: str | None = None
    training_period: tuple[str, str] | None = None
    test_period: tuple[str, str] | None = None
    evaluation_reference: str | None = None
    approval_reference: str | None = None
    manifest_version: str = MANIFEST_VERSION

    def __post_init__(self) -> None:
        if self.status not in {"pending", "synthetic_test_only", "approved"}:
            raise ContractError("unsupported manifest status")
        if not self.manifest_version:
            raise ContractError("manifest contract version is required")
        if len({feature.name for feature in self.features}) != len(self.features):
            raise ContractError("feature names must be unique")
        indexes = [index for index, _ in self.label_mapping]
        if any(type(index) is not int or index < 0 for index in indexes) or len(set(indexes)) != len(indexes):
            raise ContractError("label indexes must be unique non-negative integers")
        if self.positive_class_index is not None and (
            type(self.positive_class_index) is not int
            or self.positive_class_index < 0
            or (indexes and self.positive_class_index not in indexes)
        ):
            raise ContractError("positive class index is invalid or unmapped")
        if self.score_output_kind not in {None, "scalar", "class_vector"}:
            raise ContractError("score_output_kind must be scalar or class_vector")
        if self.score_semantics not in {None, *SCORE_SEMANTICS}:
            raise ContractError("unknown model-score semantics")
        if self.score_semantics == "calibrated_probability" and not self.calibration_method:
            raise ContractError("calibrated probability requires calibration provenance")
        if self.artifact_sha256 and not re.fullmatch(r"[a-fA-F0-9]{64}", self.artifact_sha256):
            raise ContractError("artifact checksum must be SHA-256 hex")
        for period in (self.training_period, self.test_period):
            if period:
                _validate_period(period)
        if self.status == "approved":
            self.validate_for_inference()

    def validate_for_inference(self, expected_spark_version: str = "3.5.5") -> None:
        required = (
            "model_id", "model_version", "artifact_uri", "artifact_format", "artifact_sha256",
            "spark_version", "feature_schema_version", "missing_value_policy",
            "prediction_column", "score_column", "score_output_kind", "score_semantics",
            "evaluation_reference", "approval_reference",
        )
        missing = [name for name in required if not getattr(self, name)]
        if self.status != "approved" or missing:
            raise ContractError("inference manifest is not approved or is incomplete: " + ",".join(missing))
        if self.spark_version != expected_spark_version:
            raise ContractError("model Spark version does not match the approved 3.5.5 target")
        if not self.features or not self.preprocessing_pipeline or not self.label_mapping:
            raise ContractError("approved manifest needs features, fitted preprocessing, and label mapping")
        if self.positive_class_index is None:
            raise ContractError("positive class index is required")
        if self.training_period is None or self.test_period is None:
            raise ContractError("temporal training and test periods must be documented")
        for feature in self.features:
            if feature.decision_timing != "pre_transaction" or not feature.approval_reference:
                raise ContractError("each approved feature needs pre-transaction evidence")

    def to_record(self) -> dict[str, Any]:
        return {
            "manifest_version": self.manifest_version, "status": self.status,
            "model_id": self.model_id, "model_version": self.model_version,
            "artifact_uri": self.artifact_uri, "artifact_format": self.artifact_format,
            "artifact_sha256": self.artifact_sha256, "spark_version": self.spark_version,
            "feature_schema_version": self.feature_schema_version,
            "features": [feature.to_record() for feature in self.features],
            "preprocessing_pipeline": list(self.preprocessing_pipeline),
            "missing_value_policy": self.missing_value_policy,
            "label_mapping": [{"index": i, "label": label} for i, label in self.label_mapping],
            "positive_class_index": self.positive_class_index,
            "prediction_column": self.prediction_column, "score_column": self.score_column,
            "score_output_kind": self.score_output_kind, "score_semantics": self.score_semantics,
            "calibration_method": self.calibration_method,
            "training_period": list(self.training_period) if self.training_period else None,
            "test_period": list(self.test_period) if self.test_period else None,
            "evaluation_reference": self.evaluation_reference,
            "approval_reference": self.approval_reference,
        }

    @property
    def fingerprint(self) -> str:
        raw = json.dumps(self.to_record(), sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class InputValidation:
    status: str
    values: tuple[tuple[str, Any], ...] = ()
    reason_codes: tuple[str, ...] = ()


def validate_inference_features(
    manifest: ModelManifest, values: Mapping[str, Any], *, allow_synthetic: bool = False
) -> InputValidation:
    if manifest.status == "pending":
        return InputValidation("pending", reason_codes=("model_manifest_pending",))
    if manifest.status == "synthetic_test_only" and not allow_synthetic:
        return InputValidation("pending", reason_codes=("synthetic_manifest_not_enabled",))
    if not manifest.features:
        return InputValidation("pending", reason_codes=("feature_schema_pending",))
    if FORBIDDEN_FIELDS.intersection(values):
        return InputValidation("invalid", reason_codes=("forbidden_inference_field",))
    specs = {feature.name: feature for feature in manifest.features}
    if set(values) - set(specs):
        return InputValidation("invalid", reason_codes=("undeclared_inference_field",))
    if any(spec.decision_timing != "pre_transaction" for spec in manifest.features):
        return InputValidation("pending", reason_codes=("feature_timing_unapproved",))
    if any(not spec.nullable and spec.name not in values for spec in manifest.features):
        return InputValidation("unavailable", reason_codes=("required_feature_missing",))
    normalized: list[tuple[str, Any]] = []
    try:
        for spec in manifest.features:
            value = values.get(spec.name)
            if value is None:
                if not spec.nullable:
                    raise ContractError("required feature is null")
            elif spec.data_type == "string" and type(value) is not str:
                raise ContractError("feature is not a string")
            elif spec.data_type == "integer" and type(value) is not int:
                raise ContractError("feature is not an integer")
            elif spec.data_type == "boolean" and type(value) is not bool:
                raise ContractError("feature is not a boolean")
            elif spec.data_type == "decimal":
                if not isinstance(value, (Decimal, str)):
                    raise ContractError("decimal must be exact text or Decimal")
                value = Decimal(value)
                if not value.is_finite():
                    raise ContractError("decimal must be finite")
            elif spec.data_type == "timestamp_utc":
                if type(value) is not str:
                    raise ContractError("timestamp must be UTC text")
                _parse_utc(value)
            normalized.append((spec.name, value))
    except (ContractError, InvalidOperation, ValueError, TypeError):
        return InputValidation("invalid", reason_codes=("feature_type_or_value_invalid",))
    return InputValidation("available", tuple(sorted(normalized)))


@dataclass(frozen=True)
class ModelScore:
    status: str
    value: Decimal | None
    semantics: str | None
    positive_class_index: int | None
    reason_code: str

    def __post_init__(self) -> None:
        if self.status not in {"available", "unavailable", "pending"}:
            raise ContractError("unsupported model-score status")
        if not self.reason_code:
            raise ContractError("model-score reason code is required")
        if self.positive_class_index is not None and (
            type(self.positive_class_index) is not int or self.positive_class_index < 0
        ):
            raise ContractError("positive class index must be a non-negative integer")
        if self.status == "available":
            if (
                not isinstance(self.value, Decimal)
                or not self.value.is_finite()
                or self.semantics not in SCORE_SEMANTICS
            ):
                raise ContractError("available model score requires a finite decimal and semantics")
            if self.semantics in {"uncalibrated_probability", "calibrated_probability"} and not (
                Decimal(0) <= self.value <= Decimal(1)
            ):
                raise ContractError("probability score must be between zero and one")
        elif self.value is not None:
            raise ContractError("unavailable or pending model score cannot contain a value")

    def to_record(self) -> dict[str, Any]:
        return {
            "status": self.status, "value": format(self.value, "f") if self.value is not None else None,
            "semantics": self.semantics, "positive_class_index": self.positive_class_index,
            "reason_code": self.reason_code,
        }


def extract_positive_class_score(
    output: Mapping[str, Any], manifest: ModelManifest, *, allow_synthetic: bool = False
) -> ModelScore:
    if manifest.status == "pending" or (
        manifest.status == "synthetic_test_only" and not allow_synthetic
    ):
        return ModelScore("pending", None, None, manifest.positive_class_index, "model_contract_pending")
    if not manifest.score_column or not manifest.score_semantics or not manifest.score_output_kind:
        return ModelScore("pending", None, manifest.score_semantics,
                          manifest.positive_class_index, "score_contract_pending")
    if manifest.score_column not in output:
        return ModelScore("unavailable", None, manifest.score_semantics,
                          manifest.positive_class_index, "score_column_missing")
    raw = output[manifest.score_column]
    try:
        if manifest.score_output_kind == "class_vector":
            if (
                isinstance(raw, (str, bytes, bytearray, Mapping))
                or not hasattr(raw, "__len__")
                or not hasattr(raw, "__getitem__")
            ):
                raise ContractError("class-vector score output is not a vector")
            if manifest.positive_class_index is None or manifest.positive_class_index >= len(raw):
                raise ContractError("positive class index is unavailable")
            raw = raw[manifest.positive_class_index]
        if isinstance(raw, bool) or raw is None:
            raise ContractError("score is not numeric")
        if isinstance(raw, float) and not math.isfinite(raw):
            raise ContractError("score is non-finite")
        score = Decimal(str(raw))
        if not score.is_finite():
            raise ContractError("score is non-finite")
    except (ContractError, InvalidOperation, TypeError, ValueError, IndexError):
        return ModelScore("unavailable", None, manifest.score_semantics,
                          manifest.positive_class_index, "invalid_model_score")
    if manifest.score_semantics in {"uncalibrated_probability", "calibrated_probability"}:
        if not Decimal(0) <= score <= Decimal(1):
            return ModelScore("unavailable", None, manifest.score_semantics,
                              manifest.positive_class_index, "probability_out_of_range")
        if manifest.score_semantics == "calibrated_probability" and not manifest.calibration_method:
            return ModelScore("pending", None, manifest.score_semantics,
                              manifest.positive_class_index, "calibration_provenance_pending")
    return ModelScore("available", score, manifest.score_semantics,
                      manifest.positive_class_index, "model_score_available")


def _validate_period(period: tuple[str, str]) -> None:
    if len(period) != 2 or date.fromisoformat(period[0]) >= date.fromisoformat(period[1]):
        raise ContractError("temporal period must have an ISO start before its end")


def _parse_utc(value: str) -> datetime:
    try:
        result = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ContractError("invalid UTC timestamp") from exc
    if result.tzinfo is None or result.utcoffset().total_seconds() != 0:
        raise ContractError("timestamp must include UTC timezone information")
    return result
