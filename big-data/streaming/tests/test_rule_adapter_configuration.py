from datetime import datetime, timezone
from decimal import Decimal

import pytest

from streaming.rules import BurstRuleConfig, LateEventPolicy
from streaming.rules.spark_adapters import (
    R01SparkConfig,
    R02SparkConfig,
    R03SparkConfig,
    RuleConfigurationStatus,
    window_start_offset_for_anchor,
)


def test_pending_configs_do_not_carry_unapproved_production_values():
    assert R01SparkConfig().status is RuleConfigurationStatus.PENDING
    assert R03SparkConfig().thresholds_by_type == {}
    assert R02SparkConfig().burst is None
    with pytest.raises(ValueError, match="pending R03"):
        R03SparkConfig({"PAYMENT": Decimal("100")})
    with pytest.raises(ValueError, match="approved rule config"):
        R03SparkConfig({}, RuleConfigurationStatus.APPROVED, "v1")
    with pytest.raises(ValueError, match="enabled R01 config"):
        R01SparkConfig(42, RuleConfigurationStatus.SYNTHETIC_TEST_ONLY, "synthetic-r01-v1")


def test_synthetic_configs_are_explicitly_marked():
    r01 = R01SparkConfig(
        "synthetic_pre_transaction_balance",
        RuleConfigurationStatus.SYNTHETIC_TEST_ONLY,
        "synthetic-r01-v1",
    )
    r03 = R03SparkConfig(
        {"PAYMENT": Decimal("100.00")},
        RuleConfigurationStatus.SYNTHETIC_TEST_ONLY,
        "synthetic-r03-v1",
    )
    r02 = R02SparkConfig(
        BurstRuleConfig(2, 3, 1, LateEventPolicy.DROP),
        RuleConfigurationStatus.SYNTHETIC_TEST_ONLY,
        "synthetic-r02-v1",
    )
    assert r01.status is r03.status is r02.status is RuleConfigurationStatus.SYNTHETIC_TEST_ONLY


def test_spark_window_offset_anchors_step_one_for_non_epoch_anchor():
    anchor = datetime(2025, 1, 1, 1, tzinfo=timezone.utc)
    assert window_start_offset_for_anchor(anchor, 2) == "3600 seconds"
    assert window_start_offset_for_anchor(anchor, 1) == "0 seconds"


@pytest.mark.parametrize(
    ("anchor", "width"),
    [
        (datetime(2025, 1, 1, tzinfo=timezone.utc), 0),
        (datetime(2025, 1, 1, tzinfo=timezone.utc), True),
        (datetime(2025, 1, 1), 2),
        (datetime(2025, 1, 1, 0, 1, tzinfo=timezone.utc), 2),
        (None, 2),
        ("2025-01-01T00:00:00Z", 2),
    ],
)
def test_spark_window_alignment_rejects_invalid_anchor_or_width(anchor, width):
    with pytest.raises(ValueError):
        window_start_offset_for_anchor(anchor, width)
