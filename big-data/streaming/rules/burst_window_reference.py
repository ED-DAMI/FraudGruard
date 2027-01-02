from __future__ import annotations

from collections.abc import Iterable

from .models import RuleResult, result
from .transaction_burst import BurstEvent, BurstReference, BurstRuleConfig, RULE_ID, RULE_VERSION


def summarize_burst_windows(
    events: Iterable[BurstEvent], config: BurstRuleConfig
) -> tuple[RuleResult, ...]:
    """Return final sender/window results for comparison with Spark append output.

    Events are replayed in supplied arrival order so the watermark and late-event
    policy match ``BurstReference``. Only accepted, unique events contribute.
    """
    reference = BurstReference(config)
    final_counts: dict[tuple[str, int, int], int] = {}
    for event in events:
        decision = reference.process(event)
        if decision is None or not decision.available:
            continue
        evidence = dict(decision.evidence)
        if evidence.get("counted") != "True":
            continue
        sender = evidence["sender_account"]
        start = int(evidence["window_start_step"])
        width = int(evidence["window_width_steps"])
        count = int(evidence["unique_count_in_window"])
        final_counts[(sender, start, width)] = count

    summaries: list[RuleResult] = []
    for (sender, start, width), count in sorted(final_counts.items()):
        matched = count >= config.count_threshold
        summaries.append(
            result(
                RULE_ID,
                RULE_VERSION,
                matched=matched,
                reason_code=("burst_threshold_met" if matched
                             else "burst_threshold_not_met"),
                evidence={
                    "count_threshold": config.count_threshold,
                    "sender_account": sender,
                    "unique_count_in_window": count,
                    "window_end_step_exclusive": start + width,
                    "window_start_step": start,
                    "window_width_steps": width,
                },
            )
        )
    return tuple(summaries)
