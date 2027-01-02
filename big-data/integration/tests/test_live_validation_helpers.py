import csv
import subprocess
import pytest

from producer.source import inspect_dataset
from integration.run_live_validation import (
    Compose,
    RuntimeConfig,
    IntegrationError,
    parse_json_summary,
    safe_topic_name,
    unique_offsets,
    validate_delivery_summary,
    validate_replay_batches,
    validate_container_python_version,
    _validate_pytest_result,
    _synthetic_source,
    VALID_HEADER,
    SYNTHETIC_ROWS,
)


def _message(offset, row_number, step, sender="C100", txid=None, key=None, partition=1):
    return {
        "partition": partition,
        "offset": offset,
        "key": sender if key is None else key,
        "event": {
            "id_transaction": txid or f"tx-{row_number}",
            "nameOrig": sender,
            "source_row_number": row_number,
            "step": step,
            "nameDest": "C900",
            "amount": "1.00",
        },
    }


def test_generated_fixture_matches_canonical_source_header(tmp_path):
    path = tmp_path / "synthetic.csv"
    _synthetic_source(path)
    with path.open(encoding="utf-8", newline="") as stream:
        rows = list(csv.reader(stream))
    assert rows[0] == VALID_HEADER.strip().split(",")
    assert all(len(row) == len(rows[0]) for row in rows[1:])
    assert len(rows) == len(SYNTHETIC_ROWS.splitlines()) + 1
    assert inspect_dataset(path).row_count == len(SYNTHETIC_ROWS.splitlines())


def test_compose_runner_exec_targets_existing_service_only(tmp_path, monkeypatch):
    config = RuntimeConfig(
        repo_root=tmp_path, run_id="012345abcdef", run_root=tmp_path / "run",
        container_big_data="/opt/project/big-data", topic="fraudguard-it-012345abcdef",
        host_brokers="localhost:9092", spark_brokers="kafka:29092",
        spark_master_url="spark://spark-master:7077",
        spark_service="spark-master", worker_service="spark-worker",
    )
    captured = {}
    def fake_run(command, **kwargs):
        captured["command"] = command
        return subprocess.CompletedProcess(command, 0, "running", None)
    monkeypatch.setattr("integration.run_live_validation.subprocess.run", fake_run)
    result = Compose(config).run(
        ["python3", "--version"], service="spark-master",
        workdir="/opt/project/big-data", env={"PYTHONPATH": "/opt/project/big-data"},
    )
    command = captured["command"]
    assert result.returncode == 0
    assert command[command.index("exec") + 1:command.index("spark-master")] == [
        "-T", "--workdir", "/opt/project/big-data",
        "-e", "PYTHONPATH=/opt/project/big-data",
    ]
    assert command[-3:] == ["spark-master", "python3", "--version"]
    assert "up" not in command and "down" not in command


def test_topic_name_is_run_scoped_and_safe():
    assert safe_topic_name("012345abcdef") == "fraudguard-it-012345abcdef"
    with pytest.raises(ValueError):
        safe_topic_name("../../transactions")


def test_producer_summary_parser_and_acknowledgment_validation():
    summary = parse_json_summary('log line\n{"attempted":4,"delivered":4,"delivery_failed":0,"pending":0,"errors":[]}')
    validate_delivery_summary(summary, 4)
    with pytest.raises(IntegrationError, match="acknowledgments"):
        validate_delivery_summary({**summary, "delivered": 3}, 4)


def test_replay_validator_checks_ids_keys_and_partition_order():
    first = [
        _message(0, 1, 1, "C100", "tx-1"),
        _message(1, 2, 1, "C100", "tx-2"),
        _message(2, 3, 2, "C200", "tx-3", partition=0),
    ]
    second = [
        _message(3, 1, 1, "C100", "tx-1"),
        _message(4, 2, 1, "C100", "tx-2"),
        _message(5, 3, 2, "C200", "tx-3", partition=0),
    ]
    validate_replay_batches(first, second)


def test_replay_validator_rejects_key_mismatch_and_changed_ids():
    first = [_message(0, 1, 1, "C100", "tx-1")]
    with pytest.raises(IntegrationError, match="key"):
        validate_replay_batches([_message(0, 1, 1, "C100", "tx-1", key="C999")], first)
    with pytest.raises(IntegrationError, match="IDs"):
        validate_replay_batches(first, [_message(1, 1, 1, "C100", "different")])


def test_unique_offsets_reject_duplicates():
    rows = [
        {"kafka_partition": 0, "kafka_offset": 7},
        {"kafka_partition": 0, "kafka_offset": 8},
    ]
    assert unique_offsets(rows, "kafka_offset") == {(0, 7), (0, 8)}
    with pytest.raises(IntegrationError, match="duplicate"):
        unique_offsets(rows + [rows[0]], "kafka_offset")

def test_pytest_gate_accepts_zero_failure_and_skip_counts():
    summary = "================ 10 passed, 0 failed, 0 skipped in 0.34s ================"
    assert _validate_pytest_result("Spark", 0, summary) == summary


def test_pytest_gate_rejects_nonzero_skip_count():
    summary = "================ 10 passed, 0 failed, 1 skipped in 0.34s ================"
    with pytest.raises(IntegrationError, match="did not pass cleanly"):
        _validate_pytest_result("Spark", 0, summary)
def test_container_python_runtime_accepts_project_target():
    validate_container_python_version("3.11.7", "spark-master")


def test_container_python_runtime_rejects_python_38_before_topic_creation():
    with pytest.raises(IntegrationError, match="runtime target is 3.11.x"):
        validate_container_python_version("3.8.18", "spark-master")