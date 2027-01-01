import csv
import hashlib
import os
import tempfile
from contextlib import contextmanager
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Iterator

from .fingerprint import fingerprint_file


PAYSIM_HEADER = (
    "step",
    "type",
    "amount",
    "nameOrig",
    "oldbalanceOrg",
    "newbalanceOrig",
    "nameDest",
    "oldbalanceDest",
    "newbalanceDest",
    "isFraud",
    "isFlaggedFraud",
)


class SourceValidationError(ValueError):
    pass


class UnsortedSourceError(SourceValidationError):
    pass


@dataclass(frozen=True)
class SourceRow:
    source_row_number: int
    step: int
    transaction_type: str
    amount: str
    sender: str
    recipient: str


@dataclass(frozen=True)
class DatasetMetadata:
    fingerprint: str
    row_count: int
    first_step: int | None
    last_step: int | None


@dataclass(frozen=True)
class SourceSnapshot:
    path: Path
    fingerprint: str


def _signature(path: Path) -> tuple[int, int]:
    stat = path.stat()
    return stat.st_size, stat.st_mtime_ns


@contextmanager
def snapshot_source(path: Path) -> Iterator[SourceSnapshot]:
    """Copy and fingerprint the exact bytes that will be validated and replayed."""
    if not path.is_file():
        raise SourceValidationError(f"source file does not exist: {path}")
    signature_before = _signature(path)
    temporary_path: Path | None = None
    digest = hashlib.sha256()
    active_error: BaseException | None = None
    try:
        try:
            with path.open("rb") as source:
                with tempfile.NamedTemporaryFile(
                    prefix="fraudguard-paysim-",
                    suffix=".csv",
                    delete=False,
                    dir=os.environ.get("FRAUDGUARD_PRODUCER_TEMP") or None,
                ) as snapshot:
                    temporary_path = Path(snapshot.name)
                    while chunk := source.read(1024 * 1024):
                        digest.update(chunk)
                        snapshot.write(chunk)
                    snapshot.flush()
            if _signature(path) != signature_before:
                raise SourceValidationError(
                    "source file changed while its replay snapshot was being created"
                )
        except OSError as exc:
            raise SourceValidationError(
                f"cannot create or read source snapshot: {exc}"
            ) from exc

        yield SourceSnapshot(
            path=temporary_path,
            fingerprint=f"sha256:{digest.hexdigest()}",
        )
    except BaseException as exc:
        active_error = exc
        raise
    finally:
        if temporary_path is not None:
            try:
                temporary_path.unlink(missing_ok=True)
            except OSError as exc:
                cleanup_error = SourceValidationError(
                    f"could not remove temporary source snapshot: {exc}"
                )
                if active_error is None:
                    raise cleanup_error from exc
                active_error.add_note(str(cleanup_error))


def iter_source_rows(path: Path) -> Iterator[SourceRow]:
    """Stream and validate source rows with a 1-based logical CSV row number."""
    try:
        with path.open("r", encoding="utf-8-sig", newline="") as handle:
            reader = csv.reader(handle, strict=True)
            try:
                header = tuple(next(reader))
            except StopIteration as exc:
                raise SourceValidationError("source CSV is empty") from exc
            if header != PAYSIM_HEADER:
                raise SourceValidationError(
                    "invalid PaySim header; expected exactly: " + ",".join(PAYSIM_HEADER)
                )

            for row_number, values in enumerate(reader, start=1):
                if len(values) != len(PAYSIM_HEADER):
                    raise SourceValidationError(
                        f"malformed CSV record at source row {row_number}: "
                        f"expected {len(PAYSIM_HEADER)} columns, got {len(values)}"
                    )
                step_text, type_text, amount_text, sender_text, _, _, recipient_text, *_ = values
                required = {
                    "step": step_text.strip(),
                    "type": type_text.strip(),
                    "amount": amount_text.strip(),
                    "nameOrig": sender_text.strip(),
                    "nameDest": recipient_text.strip(),
                }
                missing = [name for name, value in required.items() if not value]
                if missing:
                    raise SourceValidationError(
                        f"missing required value(s) at source row {row_number}: "
                        + ", ".join(missing)
                    )
                try:
                    step = int(required["step"])
                except ValueError as exc:
                    raise SourceValidationError(
                        f"invalid integer step at source row {row_number}"
                    ) from exc
                if step < 1:
                    raise SourceValidationError(
                        f"step must be at least 1 at source row {row_number}"
                    )
                try:
                    amount = Decimal(required["amount"])
                except InvalidOperation as exc:
                    raise SourceValidationError(
                        f"invalid decimal amount at source row {row_number}"
                    ) from exc
                if not amount.is_finite():
                    raise SourceValidationError(
                        f"amount must be finite at source row {row_number}"
                    )
                yield SourceRow(
                    source_row_number=row_number,
                    step=step,
                    transaction_type=required["type"],
                    amount=required["amount"],
                    sender=required["nameOrig"],
                    recipient=required["nameDest"],
                )
    except csv.Error as exc:
        raise SourceValidationError(f"malformed CSV input: {exc}") from exc
    except UnicodeDecodeError as exc:
        raise SourceValidationError("source CSV is not valid UTF-8") from exc
    except OSError as exc:
        raise SourceValidationError(f"cannot read source CSV: {exc}") from exc


def inspect_dataset(
    path: Path, fingerprint: str | None = None
) -> DatasetMetadata:
    """Preflight the complete immutable snapshot before any message is published."""
    if not path.is_file():
        raise SourceValidationError(f"source file does not exist: {path}")
    signature_before = _signature(path)
    source_fingerprint = fingerprint or fingerprint_file(path)
    count = 0
    first_step = None
    last_step = None
    previous_key: tuple[int, int] | None = None
    for row in iter_source_rows(path):
        key = (row.step, row.source_row_number)
        if previous_key is not None and key < previous_key:
            raise UnsortedSourceError(
                f"source is not chronological at row {row.source_row_number}: "
                f"step {row.step} follows step {previous_key[0]}; no messages were published"
            )
        if first_step is None:
            first_step = row.step
        last_step = row.step
        previous_key = key
        count += 1
    if _signature(path) != signature_before:
        raise SourceValidationError("source snapshot changed during preflight")
    return DatasetMetadata(
        fingerprint=source_fingerprint,
        row_count=count,
        first_step=first_step,
        last_step=last_step,
    )
