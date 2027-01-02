from decimal import Decimal

import pytest

from streaming.rules import AbnormalAmountConfig, evaluate_abnormal_amount


@pytest.fixture
def synthetic_only_config():
    return AbnormalAmountConfig(
        {"PAYMENT": Decimal("100.00"), "TRANSFER": Decimal("500.00")}
    )


def test_synthetic_threshold_positive_negative_and_exact_boundary(synthetic_only_config):
    over = evaluate_abnormal_amount(
        transaction_type="PAYMENT", amount=Decimal("100.01"),
        config=synthetic_only_config,
    )
    equal = evaluate_abnormal_amount(
        transaction_type="PAYMENT", amount=Decimal("100.00"),
        config=synthetic_only_config,
    )
    under = evaluate_abnormal_amount(
        transaction_type="PAYMENT", amount=Decimal("99.99"),
        config=synthetic_only_config,
    )
    assert over.available and over.matched is True
    assert equal.available and equal.matched is False
    assert under.available and under.matched is False
    assert over.to_record()["evidence"] == {
        "amount": "100.01",
        "comparison": "strictly_greater_than",
        "threshold": "100.00",
        "transaction_type": "PAYMENT",
    }


def test_each_type_uses_its_own_configured_threshold(synthetic_only_config):
    payment = evaluate_abnormal_amount(
        transaction_type="PAYMENT", amount=Decimal("200"),
        config=synthetic_only_config,
    )
    transfer = evaluate_abnormal_amount(
        transaction_type="TRANSFER", amount=Decimal("200"),
        config=synthetic_only_config,
    )
    assert payment.matched is True
    assert transfer.matched is False


def test_missing_and_unsupported_thresholds_are_unavailable():
    config = AbnormalAmountConfig({})
    missing = evaluate_abnormal_amount(
        transaction_type="PAYMENT", amount=Decimal("10"), config=config
    )
    unsupported = evaluate_abnormal_amount(
        transaction_type="OTHER", amount=Decimal("10"), config=config
    )
    invalid_config = evaluate_abnormal_amount(
        transaction_type="PAYMENT", amount=Decimal("10"), config=None
    )
    assert missing.reason_code == "threshold_not_configured"
    assert unsupported.reason_code == "unsupported_transaction_type"
    assert invalid_config.reason_code == "missing_or_invalid_configuration"
    assert missing.matched is unsupported.matched is invalid_config.matched is None


@pytest.mark.parametrize(
    "threshold",
    [Decimal("-0.01"), Decimal("NaN"), Decimal("Infinity"), 1.0],
)
def test_invalid_synthetic_threshold_configuration_is_rejected(threshold):
    with pytest.raises(ValueError):
        AbnormalAmountConfig({"PAYMENT": threshold})


def test_unknown_threshold_type_is_rejected():
    with pytest.raises(ValueError):
        AbnormalAmountConfig({"OTHER": Decimal("1")})


def test_non_string_transaction_type_is_unavailable(synthetic_only_config):
    decision = evaluate_abnormal_amount(
        transaction_type=["PAYMENT"], amount=Decimal("1"),
        config=synthetic_only_config,
    )
    assert decision.reason_code == "unsupported_transaction_type"
    assert decision.matched is None


@pytest.mark.parametrize(
    "amount",
    [Decimal("-0.01"), Decimal("NaN"), Decimal("Infinity"), 1.0],
)
def test_invalid_amount_is_unavailable(synthetic_only_config, amount):
    decision = evaluate_abnormal_amount(
        transaction_type="PAYMENT", amount=amount,
        config=synthetic_only_config,
    )
    assert decision.available is False
    assert decision.matched is None
    assert decision.reason_code == "invalid_amount"


def test_decimal_precision_and_results_are_deterministic(synthetic_only_config):
    args = {
        "transaction_type": "PAYMENT",
        "amount": Decimal("100.000000000000000001"),
        "config": synthetic_only_config,
    }
    first = evaluate_abnormal_amount(**args)
    assert first == evaluate_abnormal_amount(**args)
    assert first.matched is True
