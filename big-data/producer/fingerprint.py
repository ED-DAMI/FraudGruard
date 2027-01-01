import hashlib
from pathlib import Path


def fingerprint_file(path: Path, chunk_size: int = 1024 * 1024) -> str:
    """Return a reproducible SHA-256 fingerprint of the exact file bytes."""
    digest = hashlib.sha256()
    with path.open("rb") as source:
        while chunk := source.read(chunk_size):
            digest.update(chunk)
    return f"sha256:{digest.hexdigest()}"
