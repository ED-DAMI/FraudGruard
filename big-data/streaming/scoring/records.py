from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Mapping, Sequence

from .manifest import ContractError, FORBIDDEN_FIELDS, ModelManifest, ModelScore
from .policy import (
    RuleOutcome, ScoringPolicy, StrategyEvaluation, normalize_rule_result,
)

DECISION_RECORD_VERSION = "1.0-draft"
TRANSACTION_METADATA_FIELDS = frozenset({
    "step", "type", "amount", "nameOrig", "nameDest", "source_row_number",
    "dataset_fingerprint", "event_time_utc", "event_time_mapping_id",
    "event_time_kind", "producer_sent_at_utc",
})


def transaction_decision_id(
    *,
    id_transaction: str,
    manifest: ModelManifest,
    policy: ScoringPolicy,
    rule_results: Sequence[RuleOutcome],
    rule_config_fingerprint: str,
) -> str:
    if not id_transaction or not rule_config_fingerprint:
        raise ContractError("transaction and rule configuration identities are required")
    rules = sorted((rule.rule_id, rule.rule_version) for rule in rule_results)
    payload = {
        "identity_version": "td1",
        "id_transaction": id_transaction,
        "model_manifest_fingerprint": manifest.fingerprint,
        "scoring_policy_fingerprint": policy.fingerprint,
        "rule_config_fingerprint": rule_config_fingerprint,
        "rules": rules,
    }
    return "td1:" + _fingerprint(payload)


def sender_window_alert_id(
    *,
    sender_id: str,
    window_start_utc: str,
    window_end_utc: str,
    rule_id: str,
    rule_version: str,
    rule_config_fingerprint: str,
) -> str:
    if not sender_id or not rule_id or not rule_version or not rule_config_fingerprint:
        raise ContractError("sender-window alert identity is incomplete")
    start, end = _parse_utc(window_start_utc), _parse_utc(window_end_utc)
    if start >= end:
        raise ContractError("sender window must have positive duration")
    return "wa1:" + _fingerprint({
        "identity_version": "wa1", "sender_id": sender_id,
        "window_start_utc": window_start_utc, "window_end_utc": window_end_utc,
        "rule_id": rule_id, "rule_version": rule_version,
        "rule_config_fingerprint": rule_config_fingerprint,
    })


@dataclass(frozen=True)
class TransactionDecisionRecord:
    decision_id: str
    id_transaction: str
    transaction_metadata: tuple[tuple[str, Any], ...]
    model_id: str | None
    model_version: str | None
    model_manifest_fingerprint: str
    model_score: ModelScore
    rule_results: tuple[RuleOutcome, ...]
    policy_id: str
    policy_version: str
    policy_fingerprint: str
    rule_config_fingerprint: str
    risk: StrategyEvaluation
    processing_run_id: str
    received_at_utc: str
    scored_at_utc: str
    event_time_utc: str | None = None
    persisted_at_utc: str | None = None
    record_version: str = DECISION_RECORD_VERSION

    def __post_init__(self) -> None:
        if not self.decision_id.startswith("td1:") or not self.id_transaction:
            raise ContractError("transaction decision identity is invalid")
        if not self.processing_run_id or not self.policy_id or not self.policy_version:
            raise ContractError("decision provenance is incomplete")
        if any(rule.rule_id == "R02" for rule in self.rule_results):
            raise ContractError("finalized R02 sender-window results cannot be attached to a transaction")
        _parse_utc(self.received_at_utc)
        _parse_utc(self.scored_at_utc)
        if self.persisted_at_utc:
            _parse_utc(self.persisted_at_utc)
        if self.event_time_utc:
            _parse_utc(self.event_time_utc)
        if _parse_utc(self.scored_at_utc) < _parse_utc(self.received_at_utc):
            raise ContractError("scored time precedes processing receive time")

    @property
    def processing_latency_ms(self) -> int:
        delta = _parse_utc(self.scored_at_utc) - _parse_utc(self.received_at_utc)
        return int(delta.total_seconds() * 1000)

    def to_record(self) -> dict[str, Any]:
        return {
            "record_version": self.record_version,
            "decision_id": self.decision_id,
            "id_transaction": self.id_transaction,
            "transaction": {key: _json_value(value) for key, value in self.transaction_metadata},
            "model": {
                "model_id": self.model_id, "model_version": self.model_version,
                "manifest_fingerprint": self.model_manifest_fingerprint,
                "model_score": self.model_score.to_record(),
            },
            "rules": [rule.to_record() for rule in self.rule_results],
            "scoring_policy": {
                "policy_id": self.policy_id, "policy_version": self.policy_version,
                "fingerprint": self.policy_fingerprint,
            },
            "rule_configuration_fingerprint": self.rule_config_fingerprint,
            "risk": {
                "status": self.risk.status,
                "score_risque": (
                    format(self.risk.score_risque, "f")
                    if self.risk.score_risque is not None else None
                ),
                "score_semantics": self.risk.score_semantics,
                "alert_status": self.risk.alert_status,
                "reason_code": self.risk.reason_code,
                "evidence": {key: _json_value(value) for key, value in self.risk.evidence},
            },
            "explanation": {
                "rule_results": [
                    {
                        "rule_id": rule.rule_id, "rule_version": rule.rule_version,
                        "status": rule.status, "matched": rule.matched,
                        "reason_code": rule.reason_code,
                        "evidence": {key: _json_value(value) for key, value in rule.evidence},
                    }
                    for rule in self.rule_results
                ],
                "score_reason_code": self.risk.reason_code,
                "alert_status": self.risk.alert_status,
            },
            "processing": {
                "run_id": self.processing_run_id,
                "event_time_utc": self.event_time_utc,
                "received_at_utc": self.received_at_utc,
                "scored_at_utc": self.scored_at_utc,
                "persisted_at_utc": self.persisted_at_utc,
                "processing_latency_ms": self.processing_latency_ms,
            },
        }


@dataclass(frozen=True)
class SenderWindowAlertRecord:
    window_alert_id: str
    sender_id: str
    window_start_utc: str
    window_end_utc: str
    window_count: int | None
    rule_id: str
    rule_version: str
    configuration_fingerprint: str
    status: str
    matched: bool | None
    reason_code: str
    processing_run_id: str
    processed_at_utc: str

    def __post_init__(self) -> None:
        expected = sender_window_alert_id(
            sender_id=self.sender_id, window_start_utc=self.window_start_utc,
            window_end_utc=self.window_end_utc, rule_id=self.rule_id,
            rule_version=self.rule_version,
            rule_config_fingerprint=self.configuration_fingerprint,
        )
        if self.window_alert_id != expected:
            raise ContractError("sender-window alert id does not match its identity fields")
        if self.window_count is not None and (type(self.window_count) is not int or self.window_count < 0):
            raise ContractError("window count must be a non-negative integer")
        if self.status not in {"evaluated", "unavailable", "pending"}:
            raise ContractError("invalid sender-window status")
        if self.status == "evaluated" and type(self.matched) is not bool:
            raise ContractError("evaluated window needs a boolean result")
        if self.status != "evaluated" and self.matched is not None:
            raise ContractError("unavailable or pending window cannot be treated as negative")
        if not self.reason_code or not self.processing_run_id:
            raise ContractError("sender-window provenance is incomplete")
        _parse_utc(self.processed_at_utc)

    def to_record(self) -> dict[str, Any]:
        return {
            "record_version": "1.0-draft",
            "window_alert_id": self.window_alert_id,
            "grain": "sender_window",
            "id_transaction": None,
            "sender_id": self.sender_id,
            "window_start_utc": self.window_start_utc,
            "window_end_utc": self.window_end_utc,
            "window_count": self.window_count,
            "rule_id": self.rule_id,
            "rule_version": self.rule_version,
            "configuration_fingerprint": self.configuration_fingerprint,
            "status": self.status,
            "matched": self.matched,
            "reason_code": self.reason_code,
            "processing_run_id": self.processing_run_id,
            "processed_at_utc": self.processed_at_utc,
        }


def build_transaction_decision_record(
    *,
    id_transaction: str,
    transaction_metadata: Mapping[str, Any],
    manifest: ModelManifest,
    model_score: ModelScore,
    rule_results: Sequence[Any],
    policy: ScoringPolicy,
    risk: StrategyEvaluation,
    rule_config_fingerprint: str,
    processing_run_id: str,
    received_at_utc: str,
    scored_at_utc: str,
    event_time_utc: str | None = None,
    persisted_at_utc: str | None = None,
) -> TransactionDecisionRecord:
    forbidden = FORBIDDEN_FIELDS.intersection(transaction_metadata)
    if forbidden:
        raise ContractError("decision record contains a forbidden inference or outcome field")
    if set(transaction_metadata) - set(TRANSACTION_METADATA_FIELDS):
        raise ContractError("decision record contains undeclared transaction metadata")
    normalized = tuple(sorted(
        (normalize_rule_result(item) for item in rule_results),
        key=lambda rule: (rule.rule_id, rule.rule_version),
    ))
    if len({rule.rule_id for rule in normalized}) != len(normalized):
        raise ContractError("transaction decision contains duplicate rule results")
    decision_id = transaction_decision_id(
        id_transaction=id_transaction, manifest=manifest, policy=policy,
        rule_results=normalized, rule_config_fingerprint=rule_config_fingerprint,
    )
    return TransactionDecisionRecord(
        decision_id=decision_id, id_transaction=id_transaction,
        transaction_metadata=tuple(sorted(transaction_metadata.items())),
        model_id=manifest.model_id, model_version=manifest.model_version,
        model_manifest_fingerprint=manifest.fingerprint, model_score=model_score,
        rule_results=normalized, policy_id=policy.policy_id,
        policy_version=policy.policy_version, policy_fingerprint=policy.fingerprint,
        rule_config_fingerprint=rule_config_fingerprint,
        risk=risk, processing_run_id=processing_run_id,
        received_at_utc=received_at_utc, scored_at_utc=scored_at_utc,
        event_time_utc=event_time_utc, persisted_at_utc=persisted_at_utc,
    )


def _parse_utc(value: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (AttributeError, ValueError) as exc:
        raise ContractError("timestamp must be RFC 3339 UTC") from exc
    if parsed.tzinfo is None or parsed.utcoffset().total_seconds() != 0:
        raise ContractError("timestamp must include UTC timezone information")
    return parsed


def _json_value(value: Any) -> Any:
    from decimal import Decimal
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ContractError("record values must be finite")
        return format(value, "f")
    if value is None or type(value) in {str, int, bool}:
        return value
    if isinstance(value, float):
        if value != value or value in {float("inf"), float("-inf")}:
            raise ContractError("record values must be finite")
        return value
    raise ContractError("record metadata must be JSON-safe")


def _fingerprint(value: Any) -> str:
    raw = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()