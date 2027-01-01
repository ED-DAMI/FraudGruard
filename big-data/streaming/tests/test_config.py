import pytest

from streaming.config import StreamConfig, parse_utc_anchor


def test_json_starting_offsets_and_output_destinations_are_configurable(tmp_path):
    config = StreamConfig(
        bootstrap_servers="synthetic-only",
        topic="transactions",
        starting_offsets='{"transactions":{"0":0,"1":-2}}',
        trigger_interval="2 seconds",
        checkpoint_location=str(tmp_path / "checkpoints"),
        valid_output=f"json:{tmp_path / 'valid'}",
        quarantine_output=f"json:{tmp_path / 'quarantine'}",
    )
    config.validate()
    assert config.valid_output.endswith("valid")
    assert config.quarantine_output.endswith("quarantine")


@pytest.mark.parametrize(
    "kwargs",
    [
        {"starting_offsets": "sometimes"},
        {"starting_offsets": '{"transactions":{"bad":0}}'},
        {"trigger_interval": "0 seconds"},
        {"valid_output": "hdfs://unconfirmed/path"},
    ],
)
def test_invalid_runtime_configuration_is_rejected(tmp_path, kwargs):
    config = StreamConfig(
        bootstrap_servers="synthetic-only",
        checkpoint_location=str(tmp_path / "checkpoints"),
        **kwargs,
    )
    with pytest.raises(ValueError):
        config.validate()


def test_same_valid_and_quarantine_json_path_is_rejected(tmp_path):
    destination = f"json:{tmp_path / 'one-path'}"
    config = StreamConfig(
        bootstrap_servers="synthetic-only",
        checkpoint_location=str(tmp_path / "checkpoints"),
        valid_output=destination,
        quarantine_output=destination,
    )
    with pytest.raises(ValueError, match="different paths"):
        config.validate()


def test_event_time_anchor_is_utc_and_hour_aligned():
    anchor = parse_utc_anchor("2025-01-01T00:00:00Z")
    assert anchor.isoformat() == "2025-01-01T00:00:00+00:00"
    with pytest.raises(ValueError, match="UTC"):
        parse_utc_anchor("2025-01-01T00:00:00+01:00")
    with pytest.raises(ValueError, match="hour boundary"):
        parse_utc_anchor("2025-01-01T00:05:00Z")
