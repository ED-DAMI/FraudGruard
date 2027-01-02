"""Explicit UTC pipeline timestamps and stage latency calculations."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import re


@dataclass(frozen=True)
class LatencyMeasurement:
    status: str
    milliseconds: int | None
    reason_code: str


@dataclass(frozen=True)
class PipelineLatency:
    producer_to_spark_ms: LatencyMeasurement
    spark_processing_ms: LatencyMeasurement
    scoring_to_persistence_ms: LatencyMeasurement
    producer_to_persistence_ms: LatencyMeasurement
    synthetic_event_time_utc: str | None
    event_time_status: str


def _parse_timestamp(value: str) -> datetime:
    if type(value) is not str or not re.fullmatch(
        r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|\+00:00)", value
    ):
        raise ValueError("timestamp is not text")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError("timestamp is not valid RFC 3339 text") from exc
    if parsed.tzinfo is None or parsed.utcoffset() != timezone.utc.utcoffset(parsed):
        raise ValueError("timestamp must explicitly use UTC")
    return parsed.astimezone(timezone.utc)


def _measurement(start: str | None, end: str | None) -> LatencyMeasurement:
    if start is None or end is None:
        return LatencyMeasurement("unavailable", None, "timestamp_unavailable")
    try:
        start_at, end_at = _parse_timestamp(start), _parse_timestamp(end)
    except ValueError:
        return LatencyMeasurement("invalid", None, "timestamp_invalid_or_non_utc")
    delta = end_at - start_at
    if delta.total_seconds() < 0:
        return LatencyMeasurement("invalid", None, "negative_latency")
    return LatencyMeasurement("available", int(delta.total_seconds() * 1000), "latency_available")


def calculate_pipeline_latency(
    *,
    producer_sent_at_utc: str | None,
    spark_received_at_utc: str | None,
    scored_at_utc: str | None,
    persistence_completed_at_utc: str | None,
    synthetic_event_time_utc: str | None = None,
) -> PipelineLatency:
    """Calculate wall-clock intervals; synthetic PaySim event time is metadata only."""
    event_status = "unavailable"
    normalized_event_time = None
    if synthetic_event_time_utc is not None:
        try:
            normalized_event_time = _parse_timestamp(synthetic_event_time_utc).isoformat().replace("+00:00", "Z")
            event_status = "available_synthetic_metadata"
        except ValueError:
            event_status = "invalid_synthetic_metadata"
    return PipelineLatency(
        producer_to_spark_ms=_measurement(producer_sent_at_utc, spark_received_at_utc),
        spark_processing_ms=_measurement(spark_received_at_utc, scored_at_utc),
        scoring_to_persistence_ms=_measurement(scored_at_utc, persistence_completed_at_utc),
        producer_to_persistence_ms=_measurement(producer_sent_at_utc, persistence_completed_at_utc),
        synthetic_event_time_utc=normalized_event_time,
        event_time_status=event_status,
    )
