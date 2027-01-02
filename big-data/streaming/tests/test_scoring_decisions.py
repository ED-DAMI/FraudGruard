from dataclasses import replace
from decimal import Decimal

import pytest

from streaming.scoring import (
    ContractError,
    ModelScore,
    RuleOutcome,
    ScoringPolicy,
    SenderWindowAlertRecord,
    StrategyEvaluation,
    build_transaction_decision_record,
    evaluate_risk_score,
    normalize_rule_result,
    sender_window_alert_id,
    transaction_decision_id,
)
from streaming.rules.models import RuleResult


def synthetic_manifest(model_version="test-1"):
    from streaming.scoring import FeatureSpec, ModelManifest
    return ModelManifest(
        status="synthetic_test_only", model_id="fixture", model_version=model_version,
        feature_schema_version="fixture-1",
        features=(FeatureSpec("amount", "decimal", decision_timing="pre_transaction"),),
        preprocessing_pipeline=("synthetic-only stage",),
        label_mapping=((0, "legitimate"), (1, "fraud")),
        positive_class_index=1, score_column="score", score_output_kind="scalar",
        score_semantics="raw_score",
    )


def pending_rule():
    return RuleOutcome(
        "R01", "0.1.0", "unavailable", None, "balance_unavailable",
        (("input", "pre_transaction_balance_pending"),),
    )


class SyntheticStrategy:
    strategy_id = "fixture-explicit-strategy"

    def evaluate(self, *, model_score, rule_results, parameters):
        assert rule_results[0].status == "unavailable"
        assert rule_results[0].matched is None
        return StrategyEvaluation(
            "available", Decimal("0.42"), "synthetic_fixture_score", "pending",
            "synthetic_score_only_no_alert_cutoff",
            (("fixture", "synthetic_test_only"),),
        )


def synthetic_policy():
    return ScoringPolicy(
        "fixture-policy", "test-1", status="synthetic_test_only",
        strategy_id="fixture-explicit-strategy",
        parameters=(("fixture", "only"),),
    )


def test_rule_result_normalization_preserves_unavailable_not_false():
    result = normalize_rule_result(RuleResult(
        "R01", "0.1.0", False, None, "balance_unavailable", (("balance", "missing"),)
    ))
    assert (result.status, result.matched) == ("unavailable", None)
    pending = normalize_rule_result({
        "rule_id": "R03", "rule_version": "0.1.0", "status": "pending",
        "matched": None, "reason_code": "threshold_pending", "evidence": {},
    })
    assert (pending.status, pending.matched) == ("pending", None)


def test_rule_result_inconsistent_status_is_rejected():
    with pytest.raises(ContractError):
        normalize_rule_result({
            "rule_id": "R01", "rule_version": "0.1.0", "status": "unavailable",
            "matched": False, "reason_code": "bad", "evidence": {},
        })


def test_pending_policy_and_missing_strategy_do_not_create_scores():
    model = ModelScore("pending", None, None, 1, "model_pending")
    result = evaluate_risk_score(
        ScoringPolicy("risk", "1"), model, [pending_rule()], None
    )
    assert (result.status, result.score_risque, result.alert_status) == ("pending", None, "pending")
    synthetic_disabled = evaluate_risk_score(
        synthetic_policy(), model, [pending_rule()], SyntheticStrategy()
    )
    assert synthetic_disabled.reason_code == "synthetic_policy_not_enabled"


def test_synthetic_strategy_receives_explicit_unavailable_rules():
    result = evaluate_risk_score(
        synthetic_policy(), ModelScore("pending", None, None, 1, "no_model"),
        [pending_rule()], SyntheticStrategy(), allow_synthetic=True,
    )
    assert result.status == "available"
    assert result.score_risque == Decimal("0.42")
    assert result.score_semantics == "synthetic_fixture_score"
    assert result.alert_status == "pending"


def test_strategy_must_match_the_versioned_policy():
    class WrongStrategy(SyntheticStrategy):
        strategy_id = "wrong"
    with pytest.raises(ContractError, match="does not match"):
        evaluate_risk_score(
            synthetic_policy(), ModelScore("pending", None, None, 1, "no_model"),
            [pending_rule()], WrongStrategy(), allow_synthetic=True,
        )


def test_transaction_identity_is_stable_across_run_ids_and_changes_with_versions():
    manifest = synthetic_manifest()
    policy = synthetic_policy()
    rules = (pending_rule(),)
    first = transaction_decision_id(
        id_transaction="ps1:fixture", manifest=manifest, policy=policy,
        rule_results=rules, rule_config_fingerprint="cfg-fixture",
    )
    second = transaction_decision_id(
        id_transaction="ps1:fixture", manifest=manifest, policy=policy,
        rule_results=rules, rule_config_fingerprint="cfg-fixture",
    )
    changed = transaction_decision_id(
        id_transaction="ps1:fixture", manifest=synthetic_manifest("test-2"),
        policy=policy, rule_results=rules, rule_config_fingerprint="cfg-fixture",
    )
    assert first == second
    assert first != changed
    other_config = transaction_decision_id(
        id_transaction="ps1:fixture", manifest=manifest, policy=policy,
        rule_results=rules, rule_config_fingerprint="cfg-fixture-2",
    )
    assert first != other_config


def test_transaction_record_is_explainable_and_uses_wall_clock_latency():
    manifest = synthetic_manifest()
    policy = synthetic_policy()
    score = ModelScore("available", Decimal("0.7"), "raw_score", 1, "model_score_available")
    risk = StrategyEvaluation(
        "available", Decimal("0.42"), "synthetic_fixture_score", "pending",
        "synthetic_score_only_no_alert_cutoff",
        (("fixture", "synthetic_test_only"),),
    )
    record = build_transaction_decision_record(
        id_transaction="ps1:fixture",
        transaction_metadata={"step": 4, "type": "PAYMENT", "amount": Decimal("1.25")},
        manifest=manifest, model_score=score, rule_results=[pending_rule()],
        policy=policy, risk=risk, rule_config_fingerprint="cfg-fixture",
        processing_run_id="run-a", received_at_utc="2025-01-01T00:00:00Z",
        scored_at_utc="2025-01-01T00:00:00.250Z",
        event_time_utc="2025-01-01T03:00:00Z",
    )
    payload = record.to_record()
    assert record.processing_latency_ms == 250
    assert payload["rules"][0]["matched"] is None
    assert payload["risk"]["alert_status"] == "pending"
    assert payload["rule_configuration_fingerprint"] == "cfg-fixture"
    assert "isFraud" not in str(payload)
    repeat = build_transaction_decision_record(
        id_transaction="ps1:fixture",
        transaction_metadata={"step": 4, "type": "PAYMENT", "amount": Decimal("1.25")},
        manifest=manifest, model_score=score, rule_results=[pending_rule()],
        policy=policy, risk=risk, rule_config_fingerprint="cfg-fixture",
        processing_run_id="run-b", received_at_utc="2025-01-01T00:01:00Z",
        scored_at_utc="2025-01-01T00:01:00.250Z",
    )
    assert payload["decision_id"] == repeat.decision_id
    assert payload["processing"]["run_id"] != repeat.to_record()["processing"]["run_id"]


@pytest.mark.parametrize("forbidden", ["isFraud", "isFlaggedFraud", "newbalanceOrig", "newbalanceDest"])
def test_decision_record_rejects_forbidden_fields(forbidden):
    risk = StrategyEvaluation("pending", None, None, "pending", "policy_pending")
    with pytest.raises(ContractError, match="forbidden"):
        build_transaction_decision_record(
            id_transaction="ps1:fixture",
            transaction_metadata={forbidden: 1},
            manifest=synthetic_manifest(),
            model_score=ModelScore("pending", None, None, 1, "model_pending"),
            rule_results=[], policy=synthetic_policy(), risk=risk,
            rule_config_fingerprint="cfg", processing_run_id="run",
            received_at_utc="2025-01-01T00:00:00Z",
            scored_at_utc="2025-01-01T00:00:00Z",
        )


def test_finalized_r02_window_result_cannot_be_attached_to_transaction():
    risk = StrategyEvaluation("pending", None, None, "pending", "policy_pending")
    with pytest.raises(ContractError, match="R02 sender-window"):
        build_transaction_decision_record(
            id_transaction="ps1:fixture", transaction_metadata={},
            manifest=synthetic_manifest(),
            model_score=ModelScore("pending", None, None, 1, "model_pending"),
            rule_results=[RuleOutcome("R02", "0.1.0", "evaluated", True, "burst")],
            policy=synthetic_policy(), risk=risk, rule_config_fingerprint="cfg",
            processing_run_id="run", received_at_utc="2025-01-01T00:00:00Z",
            scored_at_utc="2025-01-01T00:00:00Z",
        )


def test_sender_window_alert_has_separate_deterministic_grain():
    start, end = "2025-01-01T01:00:00Z", "2025-01-01T02:00:00Z"
    first = sender_window_alert_id(
        sender_id="C100", window_start_utc=start, window_end_utc=end,
        rule_id="R02", rule_version="0.1.0", rule_config_fingerprint="cfg",
    )
    second = sender_window_alert_id(
        sender_id="C100", window_start_utc=start, window_end_utc=end,
        rule_id="R02", rule_version="0.1.0", rule_config_fingerprint="cfg",
    )
    assert first == second
    assert first.startswith("wa1:")
def test_sender_window_record_is_not_a_transaction_decision():
    start, end = "2025-01-01T01:00:00Z", "2025-01-01T02:00:00Z"
    window_id = sender_window_alert_id(
        sender_id="C100", window_start_utc=start, window_end_utc=end,
        rule_id="R02", rule_version="0.1.0", rule_config_fingerprint="cfg",
    )
    record = SenderWindowAlertRecord(
        window_alert_id=window_id, sender_id="C100",
        window_start_utc=start, window_end_utc=end, window_count=3,
        rule_id="R02", rule_version="0.1.0",
        configuration_fingerprint="cfg", status="evaluated", matched=True,
        reason_code="synthetic_burst", processing_run_id="run-1",
        processed_at_utc="2025-01-01T02:00:01Z",
    ).to_record()
    assert record["grain"] == "sender_window"
    assert record["id_transaction"] is None
    assert record["window_alert_id"] == window_id