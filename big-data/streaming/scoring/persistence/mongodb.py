"""MongoDB alert documents and retry-safe upsert behavior behind a small protocol."""

from __future__ import annotations

import hashlib
import json
import time
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Callable, Mapping, Protocol

from ..manifest import ContractError, FORBIDDEN_FIELDS


class ReplaceOneCollection(Protocol):
    def replace_one(
        self, filter: Mapping[str, Any], replacement: Mapping[str, Any], *, upsert: bool
    ) -> Any: ...


class MongoWriteError(RuntimeError):
    """A bounded idempotent upsert did not complete."""


@dataclass(frozen=True)
class MongoWriteResult:
    alert_id: str
    grain: str
    attempts: int
    status: str


def _canonical_json(value: Any) -> str:
    try:
        return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    except (TypeError, ValueError) as exc:
        raise ContractError("alert document is not canonical JSON") from exc


def _json_safe(value: Any) -> Any:
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ContractError("MongoDB alert values must be finite")
        return format(value, "f")
    if isinstance(value, Mapping):
        if any(type(key) is not str for key in value):
            raise ContractError("MongoDB document keys must be strings")
        return {key: _json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(item) for item in value]
    if value is None or type(value) in {str, int, bool}:
        return value
    if isinstance(value, float) and value == value and value not in {float("inf"), float("-inf")}:
        return value
    raise ContractError("MongoDB alert values must be JSON-safe finite scalars")


def _record_mapping(value: Any) -> dict[str, Any]:
    if hasattr(value, "to_record"):
        value = value.to_record()
    if not isinstance(value, Mapping):
        raise ContractError("alert input must be a versioned scoring record")
    record = _json_safe(value)
    _reject_forbidden(record)
    return record


def _reject_forbidden(value: Any) -> None:
    if isinstance(value, Mapping):
        if FORBIDDEN_FIELDS.intersection(value):
            raise ContractError("MongoDB alert contains a forbidden fraud or post-transaction field")
        for item in value.values():
            _reject_forbidden(item)
    elif isinstance(value, list):
        for item in value:
            _reject_forbidden(item)


def mongo_alert_id(*, grain: str, logical_id: str) -> str:
    if grain not in {"transaction", "sender_window"} or not logical_id:
        raise ContractError("MongoDB alert identity requires a supported grain and logical id")
    identity = json.dumps(
        ["mongo-alert-v1", grain, logical_id], separators=(",", ":"), ensure_ascii=True
    )
    return "ma1:" + hashlib.sha256(identity.encode("utf-8")).hexdigest()


def alert_document(value: Any) -> dict[str, Any]:
    """Build a versioned document with explicit grain and a deterministic Mongo `_id`."""
    record = _record_mapping(value)
    if record.get("grain") == "sender_window":
        logical_id = record.get("window_alert_id")
        grain = "sender_window"
        if not logical_id or record.get("id_transaction") is not None:
            raise ContractError("sender-window alert must retain its separate grain")
        if not all(record.get(field) for field in (
            "rule_id", "rule_version", "configuration_fingerprint", "processing_run_id"
        )):
            raise ContractError("sender-window alert provenance is incomplete")
    else:
        logical_id = record.get("id_transaction")
        grain = "transaction"
        if not logical_id or not record.get("decision_id"):
            raise ContractError("transaction alert needs canonical id_transaction and decision_id provenance")
        if not all(record.get(field) for field in (
            "model", "rules", "scoring_policy", "rule_configuration_fingerprint"
        )):
            raise ContractError("transaction alert model, rule, and policy provenance is required")
        transaction = record.get("transaction", {})
        if isinstance(transaction, Mapping) and isinstance(transaction.get("amount"), float):
            raise ContractError("financial amount must not be serialized from a binary float")

    document = dict(record)
    document["_id"] = mongo_alert_id(grain=grain, logical_id=str(logical_id))
    document["grain"] = grain
    document["persistence_schema_version"] = "mongo-alert-v1"
    if grain == "transaction":
        document["canonical_transaction_id"] = record["id_transaction"]
    _canonical_json(document)
    return document


class MongoAlertWriter:
    """Retry a deterministic full-document replacement; retries target the same `_id`."""

    def __init__(
        self,
        collection: ReplaceOneCollection,
        *,
        max_attempts: int = 3,
        base_delay_seconds: float = 0.0,
        sleeper: Callable[[float], None] = time.sleep,
    ) -> None:
        if type(max_attempts) is not int or max_attempts < 1:
            raise ContractError("max_attempts must be a positive integer")
        if base_delay_seconds < 0:
            raise ContractError("retry delay cannot be negative")
        self._collection = collection
        self._max_attempts = max_attempts
        self._base_delay_seconds = base_delay_seconds
        self._sleeper = sleeper

    def upsert(self, value: Any) -> MongoWriteResult:
        document = alert_document(value)
        alert_id = document["_id"]
        grain = document["grain"]
        last_error: Exception | None = None
        for attempt in range(1, self._max_attempts + 1):
            try:
                result = self._collection.replace_one(
                    {"_id": alert_id}, document, upsert=True
                )
                status = "inserted" if getattr(result, "upserted_id", None) is not None else "matched_or_replaced"
                return MongoWriteResult(alert_id, grain, attempt, status)
            except Exception as exc:
                last_error = exc
                if attempt < self._max_attempts and self._base_delay_seconds:
                    self._sleeper(self._base_delay_seconds * (2 ** (attempt - 1)))
        raise MongoWriteError(
            f"MongoDB alert upsert failed after {self._max_attempts} attempts for {alert_id}"
        ) from last_error
