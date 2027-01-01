from datetime import datetime, timezone

import pytest

from producer.events import (
    EVENT_TIME_MAPPING_ID,
    build_event,
    event_time_for_step,
    parse_utc_anchor,
)
from producer.replay import delay_seconds
from producer.source import inspect_dataset, iter_source_rows

from conftest import make_record, write_csv


def test_synthetic_time_maps_step_one_to_configured_anchor(sample_csv):
    anchor = parse_utc_anchor("2025-01-01T00:00:00Z")
    rows = list(iter_source_rows(sample_csv))
    fingerprint = inspect_dataset(sample_csv).fingerprint
    event = build_event(
        rows[0],
        fingerprint,
        sent_at=datetime(2025, 1, 2, tzinfo=timezone.utc),
        event_time_anchor=anchor,
    )
    assert event["event_time_utc"] == "2025-01-01T00:00:00Z"
    assert event["event_time_mapping_id"] == EVENT_TIME_MAPPING_ID
    assert event["event_time_kind"] == "synthetic_hour_boundary"
    assert event["producer_sent_at_utc"] == "2025-01-02T00:00:00Z"


def test_synthetic_time_preserves_hour_steps(sample_csv):
    anchor = parse_utc_anchor("2025-01-01T00:00:00Z")
    rows = list(iter_source_rows(sample_csv))
    assert event_time_for_step(rows[2].step, anchor) == "2025-01-01T02:00:00Z"


def test_anchor_requires_utc_and_hour_boundary():
    with pytest.raises(ValueError, match="UTC"):
        parse_utc_anchor("2025-01-01T00:00:00")
    with pytest.raises(ValueError, match="hour boundary"):
        parse_utc_anchor("2025-01-01T00:30:00Z")


def test_event_has_no_label_or_balance_fields(sample_csv):
    row = next(iter_source_rows(sample_csv))
    event = build_event(
        row,
        inspect_dataset(sample_csv).fingerprint,
        sent_at=datetime(2025, 1, 2, tzinfo=timezone.utc),
    )
    forbidden = {
        "isFraud",
        "isFlaggedFraud",
        "oldbalanceOrg",
        "oldbalanceDest",
        "newbalanceOrig",
        "newbalanceDest",
    }
    assert forbidden.isdisjoint(event)
    assert event["event_time_utc"] is None


def test_replay_delay_calculation_and_no_sleep_for_same_step():
    assert delay_seconds(None, 1, 3600) == 0
    assert delay_seconds(1, 1, 3600) == 0
    assert delay_seconds(1, 3, 3600) == 2
    assert delay_seconds(1, 3, 1) == 7200
    with pytest.raises(ValueError, match="chronological"):
        delay_seconds(3, 2, 3600)
    with pytest.raises(ValueError, match="greater than zero"):
        delay_seconds(None, 1, 0)


def test_invalid_amount_is_rejected(tmp_path):
    record = make_record()
    record[2] = "not-a-decimal"
    path = write_csv(tmp_path / "bad-amount.csv", [record])
    from producer.source import SourceValidationError, inspect_dataset

    with pytest.raises(SourceValidationError, match="invalid decimal amount"):
        inspect_dataset(path)
