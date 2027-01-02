from decimal import Decimal

import pytest

from streaming.scoring import (
    ContractError,
    FeatureSpec,
    ModelManifest,
    ModelScore,
    extract_positive_class_score,
    validate_inference_features,
)


def synthetic_manifest(**updates):
    values = {
        "status": "synthetic_test_only",
        "model_id": "synthetic-fixture",
        "model_version": "test-1",
        "feature_schema_version": "fixture-1",
        "features": (
            FeatureSpec("amount", "decimal", decision_timing="pre_transaction"),
            FeatureSpec("type", "string", decision_timing="pre_transaction"),
        ),
        "preprocessing_pipeline": ("synthetic-only identity stage",),
        "label_mapping": ((0, "legitimate"), (1, "fraud")),
        "positive_class_index": 1,
        "score_column": "fixture_scores",
        "score_output_kind": "class_vector",
        "score_semantics": "uncalibrated_probability",
    }
    values.update(updates)
    return ModelManifest(**values)


def test_pending_manifest_never_authorizes_inference():
    result = validate_inference_features(ModelManifest(), {"amount": "1.00"})
    assert result.status == "pending"
    assert result.reason_codes == ("model_manifest_pending",)


def test_synthetic_feature_contract_requires_explicit_test_enablement():
    manifest = synthetic_manifest()
    values = {"amount": "1.25", "type": "PAYMENT"}
    assert validate_inference_features(manifest, values).status == "pending"
    result = validate_inference_features(manifest, values, allow_synthetic=True)
    assert result.status == "available"
    assert dict(result.values)["amount"] == Decimal("1.25")


@pytest.mark.parametrize("field", ["isFraud", "isFlaggedFraud", "newbalanceOrig", "newbalanceDest"])
def test_forbidden_fields_are_rejected_before_feature_projection(field):
    result = validate_inference_features(
        synthetic_manifest(), {"amount": "1.00", "type": "PAYMENT", field: 1},
        allow_synthetic=True,
    )
    assert result.status == "invalid"
    assert result.reason_codes == ("forbidden_inference_field",)


def test_unexpected_missing_and_wrong_type_features_are_distinct():
    manifest = synthetic_manifest()
    missing = validate_inference_features(manifest, {"type": "PAYMENT"}, allow_synthetic=True)
    unexpected = validate_inference_features(
        manifest, {"amount": "1.00", "type": "PAYMENT", "extra": 3}, allow_synthetic=True
    )
    invalid = validate_inference_features(
        manifest, {"amount": 1.0, "type": "PAYMENT"}, allow_synthetic=True
    )
    assert (missing.status, missing.reason_codes) == ("unavailable", ("required_feature_missing",))
    assert (unexpected.status, unexpected.reason_codes) == ("invalid", ("undeclared_inference_field",))
    assert (invalid.status, invalid.reason_codes) == ("invalid", ("feature_type_or_value_invalid",))


def test_unvalidated_previous_balance_keeps_feature_input_pending():
    manifest = synthetic_manifest(features=(
        FeatureSpec("oldbalanceOrg", "decimal", decision_timing="pending"),
    ))
    result = validate_inference_features(
        manifest, {"oldbalanceOrg": "10.00"}, allow_synthetic=True
    )
    assert result.status == "pending"
    assert result.reason_codes == ("feature_timing_unapproved",)


def test_outcome_and_post_transaction_fields_cannot_be_model_features():
    for field in ("isFraud", "isFlaggedFraud", "newbalanceOrig", "newbalanceDest"):
        with pytest.raises(ContractError):
            FeatureSpec(field, "integer", decision_timing="pre_transaction")


def test_incomplete_approved_model_manifest_is_rejected():
    with pytest.raises(ContractError, match="not approved or is incomplete"):
        ModelManifest(status="approved")


def test_model_score_uses_manifest_positive_class_and_declared_column():
    manifest = synthetic_manifest(score_column="raw_prediction", score_semantics="raw_margin")
    result = extract_positive_class_score(
        {"raw_prediction": [-0.8, 2.4]}, manifest, allow_synthetic=True
    )
    assert result.status == "available"
    assert result.value == Decimal("2.4")
    assert result.positive_class_index == 1
    assert result.semantics == "raw_margin"


def test_probability_semantics_are_checked_without_claiming_calibration():
    result = extract_positive_class_score(
        {"fixture_scores": [0.2, 0.7]}, synthetic_manifest(), allow_synthetic=True
    )
    assert result.status == "available"
    assert result.value == Decimal("0.7")
    assert result.semantics == "uncalibrated_probability"
    bad = extract_positive_class_score(
        {"fixture_scores": [0.2, 1.2]}, synthetic_manifest(), allow_synthetic=True
    )
    assert (bad.status, bad.reason_code) == ("unavailable", "probability_out_of_range")


@pytest.mark.parametrize("malformed_vector", ["0.7", {0: 0.2, 1: 0.7}, 0.7])
def test_class_vector_score_rejects_non_vector_output(malformed_vector):
    result = extract_positive_class_score(
        {"fixture_scores": malformed_vector}, synthetic_manifest(), allow_synthetic=True
    )
    assert result.status == "unavailable"
    assert result.reason_code == "invalid_model_score"


def test_missing_model_score_is_explicitly_unavailable():
    result = extract_positive_class_score({}, synthetic_manifest(), allow_synthetic=True)
    assert result.status == "unavailable"
    assert result.reason_code == "score_column_missing"


def test_model_score_contract_rejects_inconsistent_available_or_probability_values():
    with pytest.raises(ContractError, match="finite decimal and semantics"):
        ModelScore("available", None, "raw_score", 1, "bad")
    with pytest.raises(ContractError, match="between zero and one"):
        ModelScore("available", Decimal("1.01"), "uncalibrated_probability", 1, "bad")
    with pytest.raises(ContractError, match="cannot contain a value"):
        ModelScore("unavailable", Decimal("0"), "raw_score", 1, "bad")


def test_scalar_raw_score_does_not_assume_probability_column():
    manifest = synthetic_manifest(
        score_column="margin_value", score_output_kind="scalar", score_semantics="raw_margin"
    )
    result = extract_positive_class_score(
        {"margin_value": "-3.25"}, manifest, allow_synthetic=True
    )
    assert result.status == "available"
    assert result.value == Decimal("-3.25")
    assert result.semantics == "raw_margin"
