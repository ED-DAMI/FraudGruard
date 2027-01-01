from datetime import datetime, timedelta, timezone

from . import CONTRACT_VERSION
from .identity import make_transaction_id
from .source import SourceRow


EVENT_TIME_MAPPING_ID = "step-1-at-anchor-v1"
EVENT_TIME_KIND = "synthetic_hour_boundary"


def parse_utc_anchor(value: str) -> datetime:
    normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError as exc:
        raise ValueError("event-time anchor must be an ISO-8601 UTC timestamp") from exc
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        raise ValueError("event-time anchor must include a UTC timezone")
    if parsed.minute or parsed.second or parsed.microsecond:
        raise ValueError("event-time anchor must be aligned to an hour boundary")
    return parsed.astimezone(timezone.utc)


def format_utc(value: datetime) -> str:
    if value.tzinfo is None:
        raise ValueError("timestamp must be timezone-aware")
    return value.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def event_time_for_step(step: int, anchor: datetime | None) -> str | None:
    if anchor is None:
        return None
    if anchor.tzinfo is None or anchor.utcoffset() != timedelta(0):
        raise ValueError("event-time anchor must be timezone-aware UTC")
    if anchor.minute or anchor.second or anchor.microsecond:
        raise ValueError("event-time anchor must be aligned to an hour boundary")
    if step < 1:
        raise ValueError("step must be at least 1")
    # The configured anchor is the synthetic hour boundary for step 1.
    mapped = anchor.astimezone(timezone.utc) + timedelta(hours=step - 1)
    return format_utc(mapped)


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def build_event(
    row: SourceRow,
    dataset_fingerprint: str,
    sent_at: datetime,
    event_time_anchor: datetime | None = None,
) -> dict[str, object]:
    event_time = event_time_for_step(row.step, event_time_anchor)
    return {
        "contract_version": CONTRACT_VERSION,
        "id_transaction": make_transaction_id(
            dataset_fingerprint, row.source_row_number
        ),
        "dataset_fingerprint": dataset_fingerprint,
        "source_row_number": row.source_row_number,
        "step": row.step,
        "event_time_utc": event_time,
        "event_time_mapping_id": (
            EVENT_TIME_MAPPING_ID if event_time is not None else None
        ),
        "event_time_kind": EVENT_TIME_KIND if event_time is not None else None,
        "producer_sent_at_utc": format_utc(sent_at),
        "type": row.transaction_type,
        "amount": row.amount,
        "nameOrig": row.sender,
        "nameDest": row.recipient,
    }
