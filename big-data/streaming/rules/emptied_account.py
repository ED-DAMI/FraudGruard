from __future__ import annotations

from decimal import Decimal

from .models import RuleResult, decimal_text, result

RULE_ID = "R01"
RULE_VERSION = "0.1.0"


def evaluate_emptied_account(*, amount: Decimal,
                             pre_transaction_balance: Decimal | None) -> RuleResult:
    """Reference rule; balance is an explicit input and is not a live event field."""
    if pre_transaction_balance is None:
        return result(RULE_ID, RULE_VERSION, matched=None,
                      reason_code="pre_transaction_balance_unavailable",
                      evidence={"amount": decimal_text(amount)})
    if not isinstance(amount, Decimal) or not amount.is_finite() or amount < 0:
        return result(RULE_ID, RULE_VERSION, matched=None,
                      reason_code="invalid_amount",
                      evidence={"amount": decimal_text(amount),
                                "pre_transaction_balance": decimal_text(pre_transaction_balance)})
    if (not isinstance(pre_transaction_balance, Decimal)
            or not pre_transaction_balance.is_finite()
            or pre_transaction_balance < 0):
        return result(RULE_ID, RULE_VERSION, matched=None,
                      reason_code="invalid_pre_transaction_balance",
                      evidence={"amount": decimal_text(amount),
                                "pre_transaction_balance": decimal_text(pre_transaction_balance)})
    evidence = {"amount": decimal_text(amount),
                "pre_transaction_balance": decimal_text(pre_transaction_balance)}
    if amount > pre_transaction_balance:
        return result(RULE_ID, RULE_VERSION, matched=None,
                      reason_code="amount_exceeds_pre_transaction_balance",
                      evidence=evidence)
    if pre_transaction_balance == 0:
        return result(RULE_ID, RULE_VERSION, matched=False,
                      reason_code="account_was_already_empty", evidence=evidence)
    emptied = amount == pre_transaction_balance
    evidence["comparison"] = "amount_equals_positive_pre_transaction_balance"
    return result(RULE_ID, RULE_VERSION, matched=emptied,
                  reason_code=("full_pre_transaction_balance_consumed" if emptied
                               else "pre_transaction_balance_not_fully_consumed"),
                  evidence=evidence)
