from streaming.scoring.persistence import calculate_pipeline_latency


def test_latency_stages_use_wall_clock_and_keep_synthetic_event_time_separate():
    result = calculate_pipeline_latency(
        producer_sent_at_utc="2025-01-01T00:00:00.000Z",
        spark_received_at_utc="2025-01-01T00:00:00.125Z",
        scored_at_utc="2025-01-01T00:00:00.375Z",
        persistence_completed_at_utc="2025-01-01T00:00:01.000Z",
        synthetic_event_time_utc="2025-01-01T09:00:00Z",
    )
    assert result.producer_to_spark_ms.milliseconds == 125
    assert result.spark_processing_ms.milliseconds == 250
    assert result.scoring_to_persistence_ms.milliseconds == 625
    assert result.producer_to_persistence_ms.milliseconds == 1000
    assert result.synthetic_event_time_utc == "2025-01-01T09:00:00Z"
    assert result.event_time_status == "available_synthetic_metadata"


def test_missing_latency_timestamps_are_unavailable_not_zero():
    result = calculate_pipeline_latency(
        producer_sent_at_utc=None, spark_received_at_utc=None,
        scored_at_utc=None, persistence_completed_at_utc=None,
    )
    assert result.producer_to_spark_ms.status == "unavailable"
    assert result.producer_to_spark_ms.milliseconds is None
    assert result.producer_to_persistence_ms.reason_code == "timestamp_unavailable"


def test_invalid_non_utc_and_negative_latency_are_reported():
    result = calculate_pipeline_latency(
        producer_sent_at_utc="2025-01-01T00:00:02Z",
        spark_received_at_utc="2025-01-01T00:00:01-05:00",
        scored_at_utc="not-a-time",
        persistence_completed_at_utc="2025-01-01T00:00:00Z",
        synthetic_event_time_utc="2025-01-01T00:00:00",
    )
    assert result.producer_to_spark_ms.status == "invalid"
    assert result.spark_processing_ms.status == "invalid"
    assert result.producer_to_persistence_ms.reason_code == "negative_latency"
    assert result.event_time_status == "invalid_synthetic_metadata"
