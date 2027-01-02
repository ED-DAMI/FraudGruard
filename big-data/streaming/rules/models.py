from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Tuple

Evidence = Tuple[Tuple[str, str], ...]


@dataclass(frozen=True)
class RuleResult:
    """Versioned decision; unavailable inputs never become a false/safe result."""
    rule_id: str
    rule_version: str
    available: bool
    matched: bool | None
    reason_code: str
    evidence: Evidence = ()

    def __post_init__(self) -> None:
        if not self.rule_id or not self.rule_version or not self.reason_code:
            raise ValueError("rule identity, version, and reason code are required")
        if type(self.available) is not bool:
            raise ValueError("available must be a bool")
        if self.available and type(self.matched) is not bool:
            raise ValueError("available results must contain a boolean match")
        if not self.available and self.matched is not None:
            raise ValueError("unavailable results must use matched=None")
        keys = [key for key, _ in self.evidence]
        if keys != sorted(keys) or len(keys) != len(set(keys)):
            raise ValueError("evidence keys must be unique and sorted")

    def to_record(self) -> dict[str, Any]:
        return {
            "rule_id": self.rule_id,
            "rule_version": self.rule_version,
            "available": self.available,
            "matched": self.matched,
            "reason_code": self.reason_code,
            "evidence": dict(self.evidence),
        }


def decimal_text(value: Any) -> str:
    if isinstance(value, Decimal):
        return format(value, "f")
    return f"<{type(value).__name__}>"


def result(rule_id: str, rule_version: str, *, matched: bool | None,
           reason_code: str, evidence: dict[str, Any] | None = None) -> RuleResult:
    normalized = tuple(sorted((key, str(value)) for key, value in (evidence or {}).items()))
    return RuleResult(rule_id, rule_version, matched is not None, matched,
                      reason_code, normalized)
