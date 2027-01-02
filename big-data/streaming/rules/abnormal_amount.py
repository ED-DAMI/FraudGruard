from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from decimal import Decimal
from types import MappingProxyType

from .models import RuleResult, decimal_text, result

RULE_ID = "R03"
RULE_VERSION = "0.1.0"
SUPPORTED_TRANSACTION_TYPES = frozenset(
    {"CASH_IN", "CASH_OUT", "DEBIT", "PAYMENT", "TRANSFER"}
)


@dataclass(frozen=True, init=False)
class AbnormalAmountConfig:
    thresholds_by_type: Mapping[str, Decimal]

    def __init__(self, thresholds_by_type: Mapping[str, Decimal]) -> None:
        if not isinstance(thresholds_by_type, Mapping):
            raise ValueError("thresholds_by_type must be a mapping")
        normalized: dict[str, Decimal] = {}
        for transaction_type, threshold in thresholds_by_type.items():
            if (not isinstance(transaction_type, str)
                    or transaction_type not in SUPPORTED_TRANSACTION_TYPES):
                raise ValueError(f"unsupported threshold transaction type: {transaction_type!r}")
            if (not isinstance(threshold, Decimal) or not threshold.is_finite()
                    or threshold < 0):
                raise ValueError(
                    f"threshold for {transaction_type} must be a finite non-negative Decimal"
                )
            normalized[transaction_type] = threshold
        object.__setattr__(self, "thresholds_by_type",
                           MappingProxyType(dict(sorted(normalized.items()))))


def evaluate_abnormal_amount(*, transaction_type: str, amount: Decimal,
                             config: AbnormalAmountConfig) -> RuleResult:
    if not isinstance(config, AbnormalAmountConfig):
        return result(RULE_ID, RULE_VERSION, matched=None,
                      reason_code="missing_or_invalid_configuration")
    if (not isinstance(transaction_type, str)
            or transaction_type not in SUPPORTED_TRANSACTION_TYPES):
        return result(RULE_ID, RULE_VERSION, matched=None,
                      reason_code="unsupported_transaction_type",
                      evidence={"transaction_type": str(transaction_type)})
    if not isinstance(amount, Decimal) or not amount.is_finite() or amount < 0:
        return result(RULE_ID, RULE_VERSION, matched=None,
                      reason_code="invalid_amount",
                      evidence={"amount": decimal_text(amount)})
    threshold = config.thresholds_by_type.get(transaction_type)
    if threshold is None:
        return result(RULE_ID, RULE_VERSION, matched=None,
                      reason_code="threshold_not_configured",
                      evidence={"transaction_type": transaction_type})
    abnormal = amount > threshold
    return result(
        RULE_ID, RULE_VERSION, matched=abnormal,
        reason_code=("amount_exceeds_type_threshold" if abnormal
                     else "amount_at_or_below_type_threshold"),
        evidence={"amount": decimal_text(amount),
                  "comparison": "strictly_greater_than",
                  "threshold": decimal_text(threshold),
                  "transaction_type": transaction_type},
    )
