from streaming.rules.burst_window_reference import summarize_burst_windows
from streaming.rules import BurstEvent, BurstRuleConfig, LateEventPolicy


def config(**overrides):
    values = {
        "window_width_steps": 2,
        "count_threshold": 2,
        "watermark_delay_steps": 1,
        "late_event_policy": LateEventPolicy.REPORT_UNAVAILABLE,
    }
    values.update(overrides)
    return BurstRuleConfig(**values)


def test_finalized_window_summary_counts_unique_ids_by_sender_and_window():
    events = [
        BurstEvent("a-1", "C100", 1),
        BurstEvent("b-1", "C200", 1),
        BurstEvent("a-2", "C100", 2),
        BurstEvent("a-2", "C100", 2),
        BurstEvent("a-3", "C100", 3),
    ]
    results = summarize_burst_windows(events, config())
    evidence = [dict(item.evidence) for item in results]
    assert [(row["sender_account"], int(row["window_start_step"]),
             int(row["unique_count_in_window"]), item.matched)
            for row, item in zip(evidence, results)] == [
        ("C100", 1, 2, True),
        ("C100", 3, 1, False),
        ("C200", 1, 1, False),
    ]
    assert results == summarize_burst_windows(events, config())


def test_finalized_window_summary_does_not_count_late_events():
    events = [
        BurstEvent("new", "C100", 5),
        BurstEvent("late", "C100", 2),
    ]
    result, = summarize_burst_windows(events, config())
    assert dict(result.evidence)["unique_count_in_window"] == "1"
    assert result.matched is False
