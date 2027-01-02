from types import SimpleNamespace

import pytest

from streaming.scoring import ContractError
from streaming.scoring.persistence import (
    MongoAlertWriter,
    MongoWriteError,
    alert_document,
    mongo_alert_id,
)


def transaction_record(amount="12345678901234567890.00000001"):
    return {
        "record_version": "1.0-draft",
        "decision_id": "td1:decision-a",
        "id_transaction": "ps1:fixture:1",
        "transaction": {"amount": amount, "type": "TRANSFER"},
        "model": {
            "model_id": "synthetic", "model_version": "fixture-1",
            "manifest_fingerprint": "manifest-fixture",
            "model_score": {
                "status": "unavailable", "value": None, "semantics": None,
                "reason_code": "model_pending",
            },
        },
        "rules": [{"rule_id": "R01", "rule_version": "0.1", "status": "unavailable", "matched": None}],
        "scoring_policy": {"policy_id": "pending", "policy_version": "1", "fingerprint": "policy-fixture"},
        "rule_configuration_fingerprint": "rules-fixture",
        "risk": {"status": "unavailable", "score_risque": None, "alert_status": "unavailable"},
        "processing": {"run_id": "run-1", "received_at_utc": "2025-01-01T00:00:00Z"},
    }


class FakeCollection:
    def __init__(self, failures=0):
        self.failures = failures
        self.documents = {}
        self.calls = []

    def replace_one(self, filter, replacement, *, upsert):
        self.calls.append((filter, replacement, upsert))
        if self.failures:
            self.failures -= 1
            raise OSError("synthetic temporary storage failure")
        created = filter["_id"] not in self.documents
        self.documents[filter["_id"]] = dict(replacement)
        return SimpleNamespace(upserted_id=filter["_id"] if created else None)


def test_alert_document_has_stable_identity_grain_and_decimal_text():
    first = alert_document(transaction_record())
    second = alert_document(transaction_record())
    assert first["_id"] == second["_id"]
    assert first["_id"] == mongo_alert_id(grain="transaction", logical_id="ps1:fixture:1")
    assert first["canonical_transaction_id"] == "ps1:fixture:1"
    assert first["grain"] == "transaction"
    assert first["transaction"]["amount"] == "12345678901234567890.00000001"
    assert first["model"]["model_score"]["status"] == "unavailable"
    assert first["model"]["model_score"]["value"] is None


def test_repeated_alert_upsert_uses_same_id_and_upsert_semantics():
    collection = FakeCollection()
    writer = MongoAlertWriter(collection)
    first = writer.upsert(transaction_record())
    second = writer.upsert(transaction_record())
    assert first.alert_id == second.alert_id
    assert first.grain == "transaction"
    assert second.status == "matched_or_replaced"
    assert len(collection.documents) == 1
    assert all(call[2] is True for call in collection.calls)
    assert collection.calls[0][0] == collection.calls[1][0]


def test_rescored_transaction_keeps_canonical_id_and_is_an_upsert_not_a_new_document():
    collection = FakeCollection()
    writer = MongoAlertWriter(collection)
    first = writer.upsert(transaction_record())
    rescored = transaction_record()
    rescored["decision_id"] = "td1:decision-new-model"
    second = writer.upsert(rescored)
    assert first.alert_id == second.alert_id
    assert len(collection.documents) == 1
    assert next(iter(collection.documents.values()))["decision_id"] == "td1:decision-new-model"


def test_retry_after_partial_failure_targets_same_deterministic_id():
    collection = FakeCollection(failures=1)
    result = MongoAlertWriter(collection, max_attempts=2).upsert(transaction_record())
    assert result.attempts == 2
    assert len(collection.calls) == 2
    assert collection.calls[0][0] == collection.calls[1][0]


def test_retry_exhaustion_is_reported_without_changing_alert_identity():
    collection = FakeCollection(failures=9)
    with pytest.raises(MongoWriteError, match="3 attempts"):
        MongoAlertWriter(collection, max_attempts=3).upsert(transaction_record())
    assert len({call[0]["_id"] for call in collection.calls}) == 1


def test_sender_window_alert_uses_its_own_grain_and_identity():
    window = {
        "record_version": "1.0-draft", "grain": "sender_window",
        "window_alert_id": "wa1:window-a", "id_transaction": None,
        "sender_id": "C100", "window_start_utc": "2025-01-01T00:00:00Z",
        "window_end_utc": "2025-01-01T01:00:00Z", "window_count": 4,
        "rule_id": "R02", "rule_version": "0.1", "configuration_fingerprint": "cfg-a",
        "processing_run_id": "run-1",
    }
    document = alert_document(window)
    assert document["grain"] == "sender_window"
    assert document["_id"] == mongo_alert_id(grain="sender_window", logical_id="wa1:window-a")
    assert document["_id"] != mongo_alert_id(grain="transaction", logical_id="wa1:window-a")


@pytest.mark.parametrize("amount", [1.25, float("inf")])
def test_binary_float_financial_amount_is_rejected(amount):
    with pytest.raises(ContractError):
        alert_document(transaction_record(amount=amount))


def test_forbidden_fraud_fields_are_rejected_recursively():
    value = transaction_record()
    value["transaction"]["isFraud"] = 0
    with pytest.raises(ContractError, match="forbidden"):
        alert_document(value)
