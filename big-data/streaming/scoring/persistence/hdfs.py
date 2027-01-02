"""Versioned scored-row batches with a local filesystem test double.

This module does not connect to HDFS. Its rename-based protocol is a proposal that
must be validated against the team's HDFS 3.4.1 deployment before use there.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import tempfile
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Iterable, Mapping, Protocol

from ..manifest import ContractError, FORBIDDEN_FIELDS


class HdfsPersistenceError(ContractError):
    """A scored-row batch violates the draft persistence contract."""


@dataclass(frozen=True)
class BatchWriteResult:
    batch_identity: str
    status: str
    rows_written: int
    duplicates_omitted: int
    output_sha256: str


class BatchStore(Protocol):
    def committed_path(self, query_id: str, run_id: str, batch_id: str) -> Path: ...
    def staged_path(self, query_id: str, run_id: str, batch_id: str) -> Path: ...
    def read_commit_marker(self, path: Path) -> dict[str, Any] | None: ...
    def iter_committed_rows(self) -> Iterable[dict[str, Any]]: ...
    def write_staging(self, query_id: str, run_id: str, batch_id: str,
                      records_payload: bytes, manifest: Mapping[str, Any]) -> None: ...
    def write_commit_marker(self, query_id: str, run_id: str, batch_id: str,
                            marker: Mapping[str, Any]) -> None: ...
    def publish(self, query_id: str, run_id: str, batch_id: str) -> None: ...


def _plain_json(value: Any) -> Any:
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise HdfsPersistenceError("scored rows cannot contain non-finite decimals")
        return format(value, "f")
    if isinstance(value, Mapping):
        if any(type(key) is not str for key in value):
            raise HdfsPersistenceError("scored-row object keys must be strings")
        return {key: _plain_json(item) for key, item in value.items()}
    if isinstance(value, (tuple, list)):
        return [_plain_json(item) for item in value]
    if value is None or type(value) in {str, int, bool}:
        return value
    if isinstance(value, float) and value == value and value not in {float("inf"), float("-inf")}:
        return value
    raise HdfsPersistenceError("scored row contains an unsupported or non-finite value")


def _json(value: Any) -> str:
    try:
        return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise HdfsPersistenceError("scored row is not canonical JSON") from exc


def _sha256(text: str | bytes) -> str:
    payload = text.encode("utf-8") if isinstance(text, str) else text
    return hashlib.sha256(payload).hexdigest()


def _safe_component(value: str, name: str) -> str:
    if type(value) is str and ".." in value:
        raise HdfsPersistenceError(f"{name} cannot contain path traversal")
    if type(value) is not str or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}", value):
        raise HdfsPersistenceError(f"{name} is not a safe batch path component")
    return value


def _reject_forbidden(value: Any) -> None:
    if isinstance(value, Mapping):
        if FORBIDDEN_FIELDS.intersection(value):
            raise HdfsPersistenceError("scored row contains a forbidden fraud or post-transaction field")
        for item in value.values():
            _reject_forbidden(item)
    elif isinstance(value, list):
        for item in value:
            _reject_forbidden(item)


def scored_transaction_envelope(value: Any) -> dict[str, Any]:
    """Normalize a decision record while retaining explicit unavailable scores."""
    if hasattr(value, "to_record"):
        value = value.to_record()
    if not isinstance(value, Mapping):
        raise HdfsPersistenceError("scored transaction must be a decision record")
    record = _plain_json(value)
    _reject_forbidden(record)
    if (
        type(record.get("record_version")) is not str
        or not isinstance(record.get("model"), Mapping)
        or not isinstance(record.get("rules"), list)
        or not isinstance(record.get("scoring_policy"), Mapping)
        or not record.get("rule_configuration_fingerprint")
        or not isinstance(record.get("risk"), Mapping)
    ):
        raise HdfsPersistenceError("scored transaction is missing versioned model, rule, policy, or risk fields")
    transaction_id = record.get("id_transaction")
    decision_id = record.get("decision_id")
    processing = record.get("processing")
    if type(transaction_id) is not str or not transaction_id:
        raise HdfsPersistenceError("scored transaction needs id_transaction")
    if type(decision_id) is not str or not decision_id.startswith("td1:"):
        raise HdfsPersistenceError("scored transaction needs a deterministic td1 decision_id")
    if not isinstance(processing, Mapping) or not processing.get("run_id"):
        raise HdfsPersistenceError("scored transaction needs processing.run_id")
    model_score = record["model"].get("model_score")
    risk = record["risk"]
    if not isinstance(model_score, Mapping) or model_score.get("status") not in {"available", "unavailable", "pending"}:
        raise HdfsPersistenceError("scored transaction needs an explicit model-score status")
    if risk.get("status") not in {"available", "unavailable", "pending"}:
        raise HdfsPersistenceError("scored transaction needs an explicit risk-score status")
    for label, score, key, semantics_key in (
        ("model", model_score, "value", "semantics"),
        ("risk", risk, "score_risque", "score_semantics"),
    ):
        if score["status"] != "available":
            if score.get(key) is not None:
                raise HdfsPersistenceError(f"unavailable {label} score must retain a null value")
        else:
            raw_score = score.get(key)
            if type(raw_score) is not str or type(score.get(semantics_key)) is not str:
                raise HdfsPersistenceError(f"available {label} score needs exact decimal text and semantics")
            try:
                decimal_score = Decimal(raw_score)
            except (InvalidOperation, ValueError) as exc:
                raise HdfsPersistenceError(f"available {label} score is not a decimal") from exc
            if not decimal_score.is_finite():
                raise HdfsPersistenceError(f"available {label} score must be finite")
    transaction = record.get("transaction", {})
    if isinstance(transaction, Mapping) and isinstance(transaction.get("amount"), float):
        raise HdfsPersistenceError("financial amount must be exact text, not a binary float")
    # Missing/unavailable model and risk scores remain explicit null/status fields in record.
    envelope = {
        "schema_version": "scored-transaction-v1",
        "decision_id": decision_id,
        "id_transaction": transaction_id,
        "canonical_transaction_id": transaction_id,
        "processing_run_id": processing["run_id"],
        "record": record,
    }
    _json(envelope)
    return envelope


def _decision_payload(envelope: Mapping[str, Any]) -> dict[str, Any]:
    record = dict(envelope["record"])
    record.pop("processing", None)
    return {
        "schema_version": envelope["schema_version"],
        "decision_id": envelope["decision_id"],
        "id_transaction": envelope["id_transaction"],
        "canonical_transaction_id": envelope["canonical_transaction_id"],
        "record": record,
    }


def _batch_identity(query_id: str, processing_run_id: str, batch_id: str) -> str:
    raw = _json(["hdfs-batch-v1", query_id, processing_run_id, batch_id])
    return "hb1:" + _sha256(raw)


class LocalFilesystemBatchStore:
    """Local test double using same-filesystem atomic replacements and directory rename."""

    def __init__(self, root: str | Path) -> None:
        self.root = Path(root)

    def _batch_path(self, area: str, query_id: str, run_id: str, batch_id: str) -> Path:
        return self.root / area / query_id / run_id / batch_id

    def committed_path(self, query_id: str, run_id: str, batch_id: str) -> Path:
        return self._batch_path("committed", query_id, run_id, batch_id)

    def staged_path(self, query_id: str, run_id: str, batch_id: str) -> Path:
        return self._batch_path("staging", query_id, run_id, batch_id)

    def read_manifest(self, path: Path) -> dict[str, Any]:
        try:
            return json.loads((path / "manifest.json").read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise HdfsPersistenceError(f"batch manifest is missing or invalid: {path}") from exc

    def read_commit_marker(self, path: Path) -> dict[str, Any] | None:
        marker = path / "_COMMIT.json"
        if not marker.is_file():
            return None
        try:
            return json.loads(marker.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise HdfsPersistenceError(f"batch commit marker is invalid: {path}") from exc

    def read_rows(self, path: Path) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        try:
            with (path / "records.jsonl").open(encoding="utf-8") as stream:
                for line in stream:
                    if line.strip():
                        rows.append(json.loads(line))
        except (OSError, json.JSONDecodeError) as exc:
            raise HdfsPersistenceError(f"batch data is missing or invalid: {path}") from exc
        return rows

    def iter_committed_rows(self) -> Iterable[dict[str, Any]]:
        root = self.root / "committed"
        if not root.exists():
            return ()
        rows: list[dict[str, Any]] = []
        for marker in sorted(root.rglob("_COMMIT.json")):
            marker_value = self.read_commit_marker(marker.parent)
            manifest = self.read_manifest(marker.parent)
            data = (marker.parent / "records.jsonl").read_bytes()
            if (
                marker_value is None
                or marker_value.get("output_sha256") != _sha256(data)
                or manifest.get("output_sha256") != marker_value.get("output_sha256")
            ):
                raise HdfsPersistenceError(f"committed batch integrity check failed: {marker.parent}")
            rows.extend(self.read_rows(marker.parent))
        return rows

    @staticmethod
    def _atomic_write(path: Path, payload: bytes) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        fd, temporary = tempfile.mkstemp(prefix=".fraudguard-", suffix=".tmp", dir=path.parent)
        try:
            with os.fdopen(fd, "wb") as stream:
                stream.write(payload)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, path)
        finally:
            try:
                os.unlink(temporary)
            except FileNotFoundError:
                pass

    def write_staging(self, query_id: str, run_id: str, batch_id: str,
                      records_payload: bytes, manifest: Mapping[str, Any]) -> None:
        stage = self.staged_path(query_id, run_id, batch_id)
        stage.mkdir(parents=True, exist_ok=True)
        self._atomic_write(stage / "records.jsonl", records_payload)
        self._atomic_write(stage / "manifest.json", (_json(manifest) + "\n").encode("utf-8"))

    def write_commit_marker(self, query_id: str, run_id: str, batch_id: str,
                            marker: Mapping[str, Any]) -> None:
        stage = self.staged_path(query_id, run_id, batch_id)
        self._atomic_write(stage / "_COMMIT.json", (_json(marker) + "\n").encode("utf-8"))

    def publish(self, query_id: str, run_id: str, batch_id: str) -> None:
        stage = self.staged_path(query_id, run_id, batch_id)
        committed = self.committed_path(query_id, run_id, batch_id)
        committed.parent.mkdir(parents=True, exist_ok=True)
        if committed.exists():
            raise HdfsPersistenceError("committed batch destination already exists")
        stage.rename(committed)


class StagedBatchWriter:
    """Idempotent staged batch writer; production HDFS adapter remains unimplemented."""

    def __init__(self, store: BatchStore) -> None:
        self._store = store

    @staticmethod
    def _check_marker(path: Path, expected_request_digest: str) -> tuple[dict[str, Any], str]:
        marker = json.loads((path / "_COMMIT.json").read_text(encoding="utf-8"))
        manifest = json.loads((path / "manifest.json").read_text(encoding="utf-8"))
        records = (path / "records.jsonl").read_bytes()
        if marker.get("request_sha256") != expected_request_digest:
            raise HdfsPersistenceError("batch identity was replayed with different logical decisions")
        if marker.get("output_sha256") != _sha256(records):
            raise HdfsPersistenceError("commit marker does not match staged batch bytes")
        if (
            manifest.get("request_sha256") != marker.get("request_sha256")
            or manifest.get("output_sha256") != marker.get("output_sha256")
            or manifest.get("row_count") != marker.get("row_count")
            or manifest.get("duplicates_omitted") != marker.get("duplicates_omitted")
        ):
            raise HdfsPersistenceError("staged manifest does not match commit marker")
        actual_rows = sum(1 for line in records.splitlines() if line.strip())
        if actual_rows != marker.get("row_count"):
            raise HdfsPersistenceError("commit marker row count does not match batch data")
        return marker, _sha256(records)

    def write_batch(self, *, query_id: str, processing_run_id: str, batch_id: str,
                    records: Iterable[Any]) -> BatchWriteResult:
        query_id = _safe_component(query_id, "query_id")
        processing_run_id = _safe_component(processing_run_id, "processing_run_id")
        batch_id = _safe_component(batch_id, "batch_id")
        envelopes: dict[str, dict[str, Any]] = {}
        logical_payloads: dict[str, str] = {}
        decision_transactions: dict[str, str] = {}
        duplicate_input_count = 0
        for item in records:
            envelope = scored_transaction_envelope(item)
            if envelope["processing_run_id"] != processing_run_id:
                raise HdfsPersistenceError("record processing run does not match batch run")
            decision_id = envelope["decision_id"]
            transaction_id = envelope["canonical_transaction_id"]
            logical_text = _json(_decision_payload(envelope))
            if decision_id in decision_transactions and decision_transactions[decision_id] != transaction_id:
                raise HdfsPersistenceError("one decision_id cannot refer to multiple transaction identities")
            decision_transactions[decision_id] = transaction_id
            if transaction_id in logical_payloads and logical_payloads[transaction_id] != logical_text:
                raise HdfsPersistenceError("conflicting duplicate records under one id_transaction are rejected in an input batch")
            if transaction_id in envelopes:
                duplicate_input_count += 1
            else:
                envelopes[transaction_id] = envelope
                logical_payloads[transaction_id] = logical_text

        ordered_ids = sorted(envelopes)
        request_text = _json({
            "decisions": [logical_payloads[key] for key in ordered_ids],
            "duplicate_input_count": duplicate_input_count,
        })
        request_digest = _sha256(request_text)
        identity = _batch_identity(query_id, processing_run_id, batch_id)
        committed = self._store.committed_path(query_id, processing_run_id, batch_id)
        staged = self._store.staged_path(query_id, processing_run_id, batch_id)

        if committed.exists():
            marker, output_digest = self._check_marker(committed, request_digest)
            return BatchWriteResult(identity, "already_committed", marker["row_count"],
                                    marker["duplicates_omitted"], output_digest)

        if staged.exists() and self._store.read_commit_marker(staged) is not None:
            marker, output_digest = self._check_marker(staged, request_digest)
            self._store.publish(query_id, processing_run_id, batch_id)
            return BatchWriteResult(identity, "recovered_commit", marker["row_count"],
                                    marker["duplicates_omitted"], output_digest)

        prior: dict[str, str] = {}
        prior_decisions: dict[str, str] = {}
        for row in self._store.iter_committed_rows():
            prior_id = row.get("canonical_transaction_id", row.get("id_transaction"))
            decision_id = row.get("decision_id")
            if type(prior_id) is str:
                logical_text = _json(_decision_payload(row))
                if prior_id in prior and prior[prior_id] != logical_text:
                    raise HdfsPersistenceError("committed store already has conflicting transaction identities")
                prior[prior_id] = logical_text
                if type(decision_id) is str:
                    if decision_id in prior_decisions and prior_decisions[decision_id] != prior_id:
                        raise HdfsPersistenceError("committed decision_id points to multiple transaction identities")
                    prior_decisions[decision_id] = prior_id

        accepted: list[dict[str, Any]] = []
        duplicates_omitted = duplicate_input_count
        for transaction_id in ordered_ids:
            envelope = envelopes[transaction_id]
            decision_id = envelope["decision_id"]
            if decision_id in prior_decisions and prior_decisions[decision_id] != transaction_id:
                raise HdfsPersistenceError("decision_id conflicts with an earlier transaction identity")
            if transaction_id in prior:
                if prior[transaction_id] != logical_payloads[transaction_id]:
                    raise HdfsPersistenceError("conflicting decisions under a committed id_transaction; this conflicts with canonical transaction deduplication")
                duplicates_omitted += 1
            else:
                accepted.append(envelope)
        records_payload = "".join(_json(row) + "\n" for row in accepted).encode("utf-8")
        output_digest = _sha256(records_payload)
        manifest = {
            "schema_version": "hdfs-batch-manifest-v1",
            "batch_identity": identity,
            "query_id": query_id,
            "processing_run_id": processing_run_id,
            "batch_id": batch_id,
            "request_sha256": request_digest,
            "output_sha256": output_digest,
            "row_count": len(accepted),
            "duplicates_omitted": duplicates_omitted,
            "canonical_transaction_ids": [row["canonical_transaction_id"] for row in accepted],
            "decision_ids": [row["decision_id"] for row in accepted],
        }
        marker = {
            "schema_version": "hdfs-commit-marker-v1",
            "batch_identity": identity,
            "request_sha256": request_digest,
            "output_sha256": output_digest,
            "row_count": len(accepted),
            "duplicates_omitted": duplicates_omitted,
        }
        self._store.write_staging(query_id, processing_run_id, batch_id, records_payload, manifest)
        self._store.write_commit_marker(query_id, processing_run_id, batch_id, marker)
        self._store.publish(query_id, processing_run_id, batch_id)
        return BatchWriteResult(identity, "committed", len(accepted), duplicates_omitted, output_digest)
