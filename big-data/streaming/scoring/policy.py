from __future__ import annotations

import hashlib
import json
import math
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Mapping, Protocol, Sequence

from .manifest import ContractError, ModelScore


@dataclass(frozen=True)
class RuleOutcome:
    rule_id: str
    rule_version: str
    status: str
    matched: bool | None
    reason_code: str
    evidence: tuple[tuple[str, Any], ...] = ()

    def __post_init__(self) -> None:
        if not self.rule_id or not self.rule_version or not self.reason_code:
            raise ContractError("rule identity and reason code are required")
        if self.status not in {"evaluated", "unavailable", "pending"}:
            raise ContractError("unsupported rule-result status")
        if self.status == "evaluated" and type(self.matched) is not bool:
            raise ContractError("evaluated rule result requires a boolean")
        if self.status != "evaluated" and self.matched is not None:
            raise ContractError("unavailable or pending rule result must keep matched=null")
        keys = [key for key, _ in self.evidence]
        if keys != sorted(keys) or len(keys) != len(set(keys)):
            raise ContractError("rule evidence keys must be unique and sorted")

    def to_record(self) -> dict[str, Any]:
        return {
            "rule_id": self.rule_id, "rule_version": self.rule_version, "status": self.status,
            "matched": self.matched, "reason_code": self.reason_code,
            "evidence": {key: _json_value(value) for key, value in self.evidence},
        }


def normalize_rule_result(value: Any) -> RuleOutcome:
    if hasattr(value, "to_record"):
        value = value.to_record()
    if not isinstance(value, Mapping):
        raise ContractError("rule result must be a mapping or expose to_record()")
    if "status" in value:
        status = value["status"]
    elif value.get("available") is True:
        status = "evaluated"
    elif value.get("available") is False:
        status = "unavailable"
    else:
        status = "pending"
    matched = value.get("matched")
    if "available" in value:
        if type(value["available"]) is not bool:
            raise ContractError("legacy rule availability must be boolean")
        legacy_status = "evaluated" if value["available"] else "unavailable"
        if "status" in value and status != legacy_status:
            raise ContractError("rule status conflicts with legacy availability")
    evidence = value.get("evidence") or {}
    if not isinstance(evidence, Mapping):
        raise ContractError("rule evidence must be a mapping")
    normalized_evidence = tuple(sorted((str(key), _json_value(item)) for key, item in evidence.items()))
    return RuleOutcome(
        rule_id=str(value.get("rule_id", "")),
        rule_version=str(value.get("rule_version", "")),
        status=str(status),
        matched=matched,
        reason_code=str(value.get("reason_code", "")),
        evidence=normalized_evidence,
    )


@dataclass(frozen=True)
class ScoringPolicy:
    policy_id: str
    policy_version: str
    status: str = "pending"
    strategy_id: str | None = None
    parameters: tuple[tuple[str, Any], ...] = ()
    approval_reference: str | None = None

    def __post_init__(self) -> None:
        if not self.policy_id or not self.policy_version:
            raise ContractError("scoring policy id and version are required")
        if self.status not in {"pending", "synthetic_test_only", "approved"}:
            raise ContractError("unsupported scoring policy status")
        keys = [key for key, _ in self.parameters]
        if keys != sorted(keys) or len(keys) != len(set(keys)):
            raise ContractError("policy parameter keys must be unique and sorted")
        for _, value in self.parameters:
            _json_value(value)
        if self.status in {"synthetic_test_only", "approved"} and not self.strategy_id:
            raise ContractError("active policy requires an explicit strategy id")
        if self.status == "approved" and not self.approval_reference:
            raise ContractError("approved policy requires an approval reference")

    def to_record(self) -> dict[str, Any]:
        return {
            "policy_id": self.policy_id, "policy_version": self.policy_version,
            "status": self.status, "strategy_id": self.strategy_id,
            "parameters": {key: _json_value(value) for key, value in self.parameters},
            "approval_reference": self.approval_reference,
        }

    @property
    def fingerprint(self) -> str:
        return _fingerprint(self.to_record())


@dataclass(frozen=True)
class StrategyEvaluation:
    status: str
    score_risque: Decimal | None
    score_semantics: str | None
    alert_status: str
    reason_code: str
    evidence: tuple[tuple[str, Any], ...] = ()

    def __post_init__(self) -> None:
        if self.status not in {"available", "unavailable", "pending"}:
            raise ContractError("unsupported scoring status")
        if self.alert_status not in {"alert", "no_alert", "unavailable", "pending"}:
            raise ContractError("unsupported alert status")
        if not self.reason_code:
            raise ContractError("score result requires a reason code")
        if self.status == "available":
            if self.score_risque is None or not self.score_risque.is_finite() or not self.score_semantics:
                raise ContractError("available risk score requires a finite value and semantics")
        elif self.score_risque is not None:
            raise ContractError("non-available score cannot contain a value")
        if self.status != "available" and self.alert_status in {"alert", "no_alert"}:
            raise ContractError("unavailable score cannot silently create a binary alert decision")
        keys = [key for key, _ in self.evidence]
        if keys != sorted(keys) or len(keys) != len(set(keys)):
            raise ContractError("score evidence keys must be unique and sorted")


class RiskScoringStrategy(Protocol):
    strategy_id: str

    def evaluate(
        self,
        *,
        model_score: ModelScore,
        rule_results: Sequence[RuleOutcome],
        parameters: Mapping[str, Any],
    ) -> StrategyEvaluation: ...


def evaluate_risk_score(
    policy: ScoringPolicy,
    model_score: ModelScore,
    rule_results: Sequence[Any],
    strategy: RiskScoringStrategy | None,
    *,
    allow_synthetic: bool = False,
) -> StrategyEvaluation:
    normalized = tuple(normalize_rule_result(result) for result in rule_results)
    if policy.status == "pending":
        return StrategyEvaluation("pending", None, None, "pending", "scoring_policy_pending")
    if policy.status == "synthetic_test_only" and not allow_synthetic:
        return StrategyEvaluation("pending", None, None, "pending", "synthetic_policy_not_enabled")
    if strategy is None:
        return StrategyEvaluation("pending", None, None, "pending", "scoring_strategy_unavailable")
    if strategy.strategy_id != policy.strategy_id:
        raise ContractError("scoring strategy does not match policy strategy_id")
    result = strategy.evaluate(
        model_score=model_score,
        rule_results=normalized,
        parameters={key: _json_value(value) for key, value in policy.parameters},
    )
    if not isinstance(result, StrategyEvaluation):
        raise ContractError("scoring strategy returned an invalid result")
    return result


def _json_value(value: Any) -> Any:
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ContractError("non-finite evidence or policy value")
        return format(value, "f")
    if value is None or type(value) in {str, int, bool}:
        return value
    if isinstance(value, float) and math.isfinite(value):
        return value
    raise ContractError("policy and evidence values must be JSON-safe finite scalars")


def _fingerprint(value: Any) -> str:
    raw = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()