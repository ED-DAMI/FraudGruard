import pytest

from streaming.rules import BurstEvent, BurstReference, BurstRuleConfig, LateEventPolicy


def config(**overrides):
    values = {
        "window_width_steps": 2,
        "count_threshold": 2,
        "watermark_delay_steps": 1,
        "late_event_policy": LateEventPolicy.REPORT_UNAVAILABLE,
    }
    values.update(overrides)
    return BurstRuleConfig(**values)


def event(transaction_id, step, sender="C100"):
    return BurstEvent(transaction_id, sender, step)


def test_burst_reference_rejects_invalid_configuration_type():
    with pytest.raises(ValueError, match="BurstRuleConfig"):
        BurstReference(None)

def test_sender_count_and_tumbling_window_boundary():
    rule = BurstReference(config())
    first = rule.process(event("tx-1", 1))
    second = rule.process(event("tx-2", 2))
    third = rule.process(event("tx-3", 3))
    assert first.available and first.matched is False
    assert second.available and second.matched is True
    assert third.available and third.matched is False
    assert second.to_record()["evidence"]["window_start_step"] == "1"
    assert second.to_record()["evidence"]["window_end_step_exclusive"] == "3"
    assert third.to_record()["evidence"]["window_start_step"] == "3"


def test_sender_counts_are_independent_and_results_deterministic():
    rule = BurstReference(config())
    first = rule.process(event("tx-1", 1, "C100"))
    other_sender = rule.process(event("tx-2", 1, "C200"))
    assert first.matched is False
    assert other_sender.matched is False
    assert other_sender == rule_result_for_same_new_rule()
    assert first.to_record()["evidence"]["sender_account"] == "C100"


def rule_result_for_same_new_rule():
    return BurstReference(config()).process(event("tx-2", 1, "C200"))


def test_exact_duplicate_id_is_not_counted_twice():
    rule = BurstReference(config())
    assert rule.process(event("same-id", 1)).matched is False
    duplicate = rule.process(event("same-id", 1))
    next_unique = rule.process(event("new-id", 1))
    assert duplicate.available is False
    assert duplicate.matched is None
    assert duplicate.reason_code == "duplicate_transaction_id"
    assert next_unique.matched is True
    assert next_unique.to_record()["evidence"]["unique_count_in_window"] == "2"


def test_conflicting_duplicate_id_is_unavailable_and_not_counted():
    rule = BurstReference(config())
    rule.process(event("same-id", 1))
    conflict = rule.process(event("same-id", 2, "C200"))
    assert conflict.available is False
    assert conflict.reason_code == "duplicate_id_conflicting_event"


@pytest.mark.parametrize(
    "overrides",
    [
        {"window_width_steps": 0},
        {"window_width_steps": True},
        {"count_threshold": 0},
        {"watermark_delay_steps": -1},
    ],
)
def test_burst_configuration_validation(overrides):
    with pytest.raises(ValueError):
        config(**overrides)


def test_late_event_is_reported_unavailable_or_explicitly_dropped():
    report_rule = BurstReference(config(watermark_delay_steps=1))
    report_rule.process(event("new-step", 5))
    reported = report_rule.process(event("late-step", 2))
    assert reported.available is False
    assert reported.matched is None
    assert reported.reason_code == "late_event_not_counted"
    assert reported.to_record()["evidence"]["watermark_step"] == "4"

    drop_rule = BurstReference(
        config(late_event_policy=LateEventPolicy.DROP, watermark_delay_steps=0)
    )
    drop_rule.process(event("new-step", 5))
    assert drop_rule.process(event("late-step", 2)) is None


def test_invalid_step_and_sender_are_unavailable():
    rule = BurstReference(config())
    bad_step = rule.process(event("bad-step", True))
    bad_sender = rule.process(event("bad-sender", 1, "  "))
    assert bad_step.reason_code == "invalid_step"
    assert bad_sender.reason_code == "missing_sender_account"
    assert bad_step.matched is None
    assert bad_sender.matched is None
