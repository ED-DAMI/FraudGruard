from __future__ import annotations

from dataclasses import dataclass
from enum import Enum

from .models import RuleResult, result

RULE_ID = "R02"
RULE_VERSION = "0.1.0"


class LateEventPolicy(str, Enum):
    DROP = "drop"
    REPORT_UNAVAILABLE = "report_unavailable"


@dataclass(frozen=True)
class BurstRuleConfig:
    window_width_steps: int
    count_threshold: int
    watermark_delay_steps: int
    late_event_policy: LateEventPolicy

    def __post_init__(self) -> None:
        if type(self.window_width_steps) is not int or self.window_width_steps < 1:
            raise ValueError("window_width_steps must be a positive integer")
        if type(self.count_threshold) is not int or self.count_threshold < 1:
            raise ValueError("count_threshold must be a positive integer")
        if type(self.watermark_delay_steps) is not int or self.watermark_delay_steps < 0:
            raise ValueError("watermark_delay_steps must be a non-negative integer")
        if not isinstance(self.late_event_policy, LateEventPolicy):
            raise ValueError("late_event_policy must be explicit")


@dataclass(frozen=True)
class BurstEvent:
    transaction_id: str
    sender_account: str
    step: int


class BurstReference:
    """Pure Python step-resolution reference. Its seen-ID state is unbounded."""
    def __init__(self, config: BurstRuleConfig) -> None:
        if not isinstance(config, BurstRuleConfig):
            raise ValueError("config must be a BurstRuleConfig")
        self.config = config
        self._maximum_step: int | None = None
        self._counts: dict[tuple[str, int], int] = {}
        self._seen: dict[str, tuple[str, int]] = {}

    @property
    def watermark_step(self) -> int | None:
        if self._maximum_step is None:
            return None
        return self._maximum_step - self.config.watermark_delay_steps

    def process(self, event: BurstEvent) -> RuleResult | None:
        if not isinstance(event, BurstEvent):
            return result(RULE_ID, RULE_VERSION, matched=None,
                          reason_code="invalid_event_type",
                          evidence={"event_type": type(event).__name__})
        if not isinstance(event.transaction_id, str) or not event.transaction_id.strip():
            return result(RULE_ID, RULE_VERSION, matched=None,
                          reason_code="invalid_transaction_id")
        if not isinstance(event.sender_account, str) or not event.sender_account.strip():
            return result(RULE_ID, RULE_VERSION, matched=None,
                          reason_code="missing_sender_account",
                          evidence={"transaction_id": event.transaction_id})
        if type(event.step) is not int or event.step < 1:
            return result(RULE_ID, RULE_VERSION, matched=None,
                          reason_code="invalid_step",
                          evidence={"transaction_id": event.transaction_id})

        signature = (event.sender_account, event.step)
        previous = self._seen.get(event.transaction_id)
        if previous is not None:
            conflict = previous != signature
            return result(RULE_ID, RULE_VERSION, matched=None,
                          reason_code=("duplicate_id_conflicting_event" if conflict
                                       else "duplicate_transaction_id"),
                          evidence={"transaction_id": event.transaction_id,
                                    "counted": False,
                                    "duplicate_sender": event.sender_account,
                                    "duplicate_step": event.step})

        self._seen[event.transaction_id] = signature
        self._maximum_step = (event.step if self._maximum_step is None
                              else max(self._maximum_step, event.step))
        watermark = self.watermark_step
        assert watermark is not None
        if event.step < watermark:
            evidence = {"step": event.step, "watermark_step": watermark,
                        "late_event_policy": self.config.late_event_policy.value,
                        "counted": False}
            if self.config.late_event_policy is LateEventPolicy.DROP:
                return None
            return result(RULE_ID, RULE_VERSION, matched=None,
                          reason_code="late_event_not_counted", evidence=evidence)

        width = self.config.window_width_steps
        window_start = ((event.step - 1) // width) * width + 1
        window_end_exclusive = window_start + width
        key = (event.sender_account, window_start)
        count = self._counts.get(key, 0) + 1
        self._counts[key] = count
        matched = count >= self.config.count_threshold
        return result(
            RULE_ID, RULE_VERSION, matched=matched,
            reason_code=("burst_threshold_met" if matched else "burst_threshold_not_met"),
            evidence={"counted": True, "count_threshold": self.config.count_threshold,
                      "sender_account": event.sender_account, "step": event.step,
                      "unique_count_in_window": count, "watermark_step": watermark,
                      "window_end_step_exclusive": window_end_exclusive,
                      "window_start_step": window_start, "window_width_steps": width},
        )
