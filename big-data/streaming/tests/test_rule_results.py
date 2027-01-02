from dataclasses import fields
from decimal import Decimal

import pytest

from streaming.rules import BurstEvent, RuleResult, evaluate_emptied_account


def test_result_boolean_and_unavailable_invariants():
    with pytest.raises(ValueError):
        RuleResult("R01", "0.1.0", True, None, "bad")
    with pytest.raises(ValueError):
        RuleResult("R01", "0.1.0", False, False, "bad")


def test_rule_inputs_and_outputs_have_no_labels_or_post_transaction_outcomes():
    forbidden = {
        "isFraud", "isFlaggedFraud", "newbalanceOrig", "newbalanceDest",
    }
    event_fields = {field.name for field in fields(BurstEvent)}
    decision_fields = set(evaluate_emptied_account(
        amount=Decimal("1"), pre_transaction_balance=Decimal("1")
    ).to_record())
    assert event_fields.isdisjoint(forbidden)
    assert decision_fields.isdisjoint(forbidden)
