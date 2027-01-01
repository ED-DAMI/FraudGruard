import hashlib


def make_transaction_id(dataset_fingerprint: str, source_row_number: int) -> str:
    """Build an ID stable for a source row and distinct for duplicate payload rows."""
    if not dataset_fingerprint.startswith("sha256:"):
        raise ValueError("dataset fingerprint must use the sha256: prefix")
    if source_row_number < 1:
        raise ValueError("source row number must be at least 1")
    canonical = (
        f"fraudguard-paysim-v1\n{dataset_fingerprint}\n{source_row_number}"
    ).encode("utf-8")
    return "ps1:" + hashlib.sha256(canonical).hexdigest()
