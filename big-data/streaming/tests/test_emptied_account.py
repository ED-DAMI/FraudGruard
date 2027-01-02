from decimal import Decimal

import pytest

from streaming.rules import evaluate_emptied_account


@pytest.mark.parametrize(
    ("amount", "balance", "expected"),
    [
        (Decimal("100.00"), Decimal("100.00"), True),
        (Decimal("99.99"), Decimal("100.00"), False),
        (Decimal("0"), Decimal("0"), False),
        (Decimal("0.300000000000000001"), Decimal("0.300000000000000001"), True),
    ],
)
def test_emptied_account_valid_positive_negative_zero_and_precision(amount, balance, expected):
    decision = evaluate_emptied_account(
        amount=amount, pre_transaction_balance=balance
    )
    assert decision.available is True
    assert decision.matched is expected
    assert decision.rule_id == "R01"
    assert decision.rule_version == "0.1.0"


def test_missing_balance_is_unavailable_not_safe():
    decision = evaluate_emptied_account(
        amount=Decimal("5.00"), pre_transaction_balance=None
    )
    assert decision.available is False
    assert decision.matched is None
    assert decision.reason_code == "pre_transaction_balance_unavailable"


@pytest.mark.parametrize(
    ("amount", "balance", "reason"),
    [
        (Decimal("1.00"), Decimal("-1.00"), "invalid_pre_transaction_balance"),
        (Decimal("2.00"), Decimal("1.00"), "amount_exceeds_pre_transaction_balance"),
        (Decimal("-0.01"), Decimal("1.00"), "invalid_amount"),
        (Decimal("NaN"), Decimal("1.00"), "invalid_amount"),
        (1.0, Decimal("1.00"), "invalid_amount"),
    ],
)
def test_invalid_balance_amount_or_inconsistent_pair_is_unavailable(amount, balance, reason):
    decision = evaluate_emptied_account(
        amount=amount, pre_transaction_balance=balance
    )
    assert decision.available is False
    assert decision.matched is None
    assert decision.reason_code == reason


def test_results_are_deterministic_and_explainable():
    args = {
        "amount": Decimal("10.25"),
        "pre_transaction_balance": Decimal("10.25"),
    }
    first = evaluate_emptied_account(**args)
    assert first == evaluate_emptied_account(**args)
    assert first.to_record()["evidence"] == {
        "amount": "10.25",
        "comparison": "amount_equals_positive_pre_transaction_balance",
        "pre_transaction_balance": "10.25",
    }
