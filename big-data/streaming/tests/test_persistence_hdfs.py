import json

import pytest

from streaming.scoring.persistence import (
    HdfsPersistenceError,
    LocalFilesystemBatchStore,
    StagedBatchWriter,
    scored_transaction_envelope,
)


def record(*, run="run-1", amount="9007199254740993.0100", score=None, status="unavailable"):
    return {
        "record_version": "1.0-draft",
        "decision_id": "td1:decision-a",
        "id_transaction": "ps1:fixture:1",
        "transaction": {"amount": amount, "type": "TRANSFER"},
        "model": {"model_score": {"status": status, "value": score}},
        "rules": [],
        "scoring_policy": {"policy_id": "fixture", "policy_version": "1", "fingerprint": "policy-fixture"},
        "rule_configuration_fingerprint": "rules-fixture",
        "risk": {"status": status, "score_risque": score, "alert_status": status},
        "processing": {"run_id": run, "received_at_utc": "2025-01-01T00:00:00Z"},
    }


def test_scored_envelope_is_versioned_keeps_missing_score_and_exact_money():
    envelope = scored_transaction_envelope(record())
    assert envelope["schema_version"] == "scored-transaction-v1"
    assert envelope["id_transaction"] == "ps1:fixture:1"
    assert envelope["record"]["transaction"]["amount"] == "9007199254740993.0100"
    assert envelope["record"]["model"]["model_score"]["value"] is None
    assert envelope["record"]["risk"]["score_risque"] is None


def test_available_scores_keep_declared_semantics():
    available = record(score="0.4200", status="available")
    available["model"]["model_score"]["semantics"] = "raw_score"
    available["risk"]["score_semantics"] = "synthetic_fixture_score"
    envelope = scored_transaction_envelope(available)
    assert envelope["record"]["risk"]["score_risque"] == "0.4200"
    assert envelope["record"]["risk"]["score_semantics"] == "synthetic_fixture_score"
    del available["risk"]["score_semantics"]
    with pytest.raises(HdfsPersistenceError, match="semantics"):
        scored_transaction_envelope(available)


def test_batch_deduplicates_same_input_and_repeat_commit_is_idempotent(tmp_path):
    writer = StagedBatchWriter(LocalFilesystemBatchStore(tmp_path))
    first = writer.write_batch(
        query_id="score-query", processing_run_id="run-1", batch_id="7",
        records=[record(), record()],
    )
    repeat = writer.write_batch(
        query_id="score-query", processing_run_id="run-1", batch_id="7",
        records=[record(), record()],
    )
    assert first.batch_identity == repeat.batch_identity
    assert (first.status, first.rows_written, first.duplicates_omitted) == ("committed", 1, 1)
    assert repeat.status == "already_committed"
    assert len(list((tmp_path / "committed").rglob("records.jsonl"))) == 1


def test_repeated_decision_in_a_later_batch_is_omitted(tmp_path):
    writer = StagedBatchWriter(LocalFilesystemBatchStore(tmp_path))
    first = writer.write_batch(query_id="q", processing_run_id="run-1", batch_id="1", records=[record()])
    second = writer.write_batch(query_id="q", processing_run_id="run-1", batch_id="2", records=[record()])
    assert first.rows_written == 1
    assert (second.rows_written, second.duplicates_omitted) == (0, 1)


def test_replayed_transaction_with_new_run_metadata_is_deduplicated_by_id_transaction(tmp_path):
    writer = StagedBatchWriter(LocalFilesystemBatchStore(tmp_path))
    writer.write_batch(query_id="q", processing_run_id="run-1", batch_id="1", records=[record()])
    replay = record(run="run-2")
    second = writer.write_batch(
        query_id="q", processing_run_id="run-2", batch_id="0", records=[replay]
    )
    assert second.rows_written == 0
    assert second.duplicates_omitted == 1


def test_different_decisions_for_same_transaction_identity_conflict(tmp_path):
    writer = StagedBatchWriter(LocalFilesystemBatchStore(tmp_path))
    writer.write_batch(query_id="q", processing_run_id="run-1", batch_id="1", records=[record()])
    rescored = record(run="run-2")
    rescored["decision_id"] = "td1:decision-new-model"
    with pytest.raises(HdfsPersistenceError, match="conflicting decisions"):
        writer.write_batch(
            query_id="q", processing_run_id="run-2", batch_id="0", records=[rescored]
        )


def test_same_decision_id_with_different_scored_content_is_rejected(tmp_path):
    writer = StagedBatchWriter(LocalFilesystemBatchStore(tmp_path))
    writer.write_batch(query_id="q", processing_run_id="run-1", batch_id="1", records=[record()])
    changed = record(amount="9007199254740993.0200")
    with pytest.raises(HdfsPersistenceError, match="conflicts"):
        writer.write_batch(query_id="q", processing_run_id="run-1", batch_id="2", records=[changed])


def test_conflicting_duplicate_id_inside_input_batch_is_rejected(tmp_path):
    writer = StagedBatchWriter(LocalFilesystemBatchStore(tmp_path))
    with pytest.raises(HdfsPersistenceError, match="conflicting duplicate"):
        writer.write_batch(
            query_id="q", processing_run_id="run-1", batch_id="1",
            records=[record(), record(amount="2.00")],
        )


def test_forbidden_inference_outcome_fields_are_rejected_recursively():
    unsafe = record()
    unsafe["transaction"]["isFraud"] = 0
    with pytest.raises(HdfsPersistenceError, match="forbidden"):
        scored_transaction_envelope(unsafe)


def test_recovery_after_commit_marker_before_publish(tmp_path):
    class FailOnceBeforePublish(LocalFilesystemBatchStore):
        failed = False

        def publish(self, query_id, run_id, batch_id):
            if not self.failed:
                self.failed = True
                raise OSError("synthetic interruption after commit marker")
            return super().publish(query_id, run_id, batch_id)

    store = FailOnceBeforePublish(tmp_path)
    writer = StagedBatchWriter(store)
    with pytest.raises(OSError, match="after commit marker"):
        writer.write_batch(query_id="q", processing_run_id="run-1", batch_id="1", records=[record()])
    staged = store.staged_path("q", "run-1", "1")
    assert (staged / "_COMMIT.json").is_file()
    recovered = writer.write_batch(query_id="q", processing_run_id="run-1", batch_id="1", records=[record()])
    assert recovered.status == "recovered_commit"
    assert store.committed_path("q", "run-1", "1").is_dir()


def test_retry_rewrites_uncommitted_stage_after_partial_data_write(tmp_path):
    class FailOnceDuringStage(LocalFilesystemBatchStore):
        failed = False

        def write_staging(self, query_id, run_id, batch_id, records_payload, manifest):
            if not self.failed:
                self.failed = True
                self.staged_path(query_id, run_id, batch_id).mkdir(parents=True, exist_ok=True)
                raise OSError("synthetic interruption before manifest")
            return super().write_staging(query_id, run_id, batch_id, records_payload, manifest)

    store = FailOnceDuringStage(tmp_path)
    writer = StagedBatchWriter(store)
    with pytest.raises(OSError, match="before manifest"):
        writer.write_batch(query_id="q", processing_run_id="run-1", batch_id="1", records=[record()])
    result = writer.write_batch(query_id="q", processing_run_id="run-1", batch_id="1", records=[record()])
    assert result.status == "committed"
    assert len(store.iter_committed_rows()) == 1


def test_deterministic_batch_identity_and_safe_path_components(tmp_path):
    writer = StagedBatchWriter(LocalFilesystemBatchStore(tmp_path))
    first = writer.write_batch(query_id="q", processing_run_id="run-1", batch_id="1", records=[record()])
    assert first.batch_identity.startswith("hb1:")
    with pytest.raises(HdfsPersistenceError, match="path traversal"):
        writer.write_batch(query_id="../outside", processing_run_id="run-1", batch_id="2", records=[])


def test_batch_manifest_has_commit_marker_and_deterministic_ids(tmp_path):
    store = LocalFilesystemBatchStore(tmp_path)
    result = StagedBatchWriter(store).write_batch(
        query_id="q", processing_run_id="run-1", batch_id="1", records=[record()]
    )
    path = store.committed_path("q", "run-1", "1")
    manifest = store.read_manifest(path)
    marker = store.read_commit_marker(path)
    rows = store.read_rows(path)
    assert manifest["schema_version"] == "hdfs-batch-manifest-v1"
    assert marker["batch_identity"] == result.batch_identity
    assert manifest["decision_ids"] == ["td1:decision-a"]
    assert json.loads((path / "records.jsonl").read_text()) == rows[0]
