from pathlib import Path

import pytest

from producer.config import ProducerConfig
from producer.fingerprint import fingerprint_file
from producer.identity import make_transaction_id
from producer.source import (
    PAYSIM_HEADER,
    SourceValidationError,
    UnsortedSourceError,
    inspect_dataset,
    iter_source_rows,
)

from conftest import make_record, write_csv


def test_valid_records_and_metadata(sample_csv):
    metadata = inspect_dataset(sample_csv)
    rows = list(iter_source_rows(sample_csv))
    assert metadata.row_count == 3
    assert (metadata.first_step, metadata.last_step) == (1, 3)
    assert [row.source_row_number for row in rows] == [1, 2, 3]
    assert [row.step for row in rows] == [1, 1, 3]


def test_invalid_header_fails_closed(tmp_path):
    path = tmp_path / "bad-header.csv"
    write_csv(path, [make_record()], header=("step", "type", "amount"))
    with pytest.raises(SourceValidationError, match="invalid PaySim header"):
        inspect_dataset(path)


def test_malformed_column_count_fails_closed(tmp_path):
    path = tmp_path / "malformed.csv"
    path.write_text(",".join(PAYSIM_HEADER) + "\n1,TRANSFER,10\n", encoding="utf-8")
    with pytest.raises(SourceValidationError, match="expected 11 columns"):
        inspect_dataset(path)


@pytest.mark.parametrize(
    ("column", "match"),
    [
        (0, "step"),
        (1, "type"),
        (2, "amount"),
        (3, "nameOrig"),
        (6, "nameDest"),
    ],
)
def test_missing_required_value_fails_closed(tmp_path, column, match):
    record = make_record()
    record[column] = ""
    path = write_csv(tmp_path / f"missing-{column}.csv", [record])
    with pytest.raises(SourceValidationError, match=match):
        inspect_dataset(path)


def test_fingerprint_is_stable_for_exact_file(sample_csv):
    assert fingerprint_file(sample_csv) == fingerprint_file(sample_csv)


def test_transaction_id_is_stable_for_same_file_and_row(sample_csv):
    fingerprint = inspect_dataset(sample_csv).fingerprint
    assert make_transaction_id(fingerprint, 2) == make_transaction_id(fingerprint, 2)


def test_identical_payload_rows_have_distinct_ids(sample_csv):
    fingerprint = inspect_dataset(sample_csv).fingerprint
    rows = list(iter_source_rows(sample_csv))
    assert rows[0].amount == rows[1].amount
    assert rows[0].sender == rows[1].sender
    assert make_transaction_id(fingerprint, 1) != make_transaction_id(fingerprint, 2)


def test_unsorted_source_is_rejected_before_publisher_creation(tmp_path):
    path = write_csv(
        tmp_path / "unsorted.csv",
        [make_record(step=2), make_record(step=1)],
    )
    publisher_created = False

    def publisher_factory(config):
        nonlocal publisher_created
        publisher_created = True
        raise AssertionError("publisher must not be created before preflight passes")

    from producer.runner import run_producer

    config = ProducerConfig(source=Path(path), dry_run=True)
    with pytest.raises(UnsortedSourceError, match="no messages were published"):
        run_producer(config, publisher_factory=publisher_factory)
    assert not publisher_created

def test_source_snapshot_is_removed_after_use(sample_csv):
    from producer.source import snapshot_source

    snapshot_path = None
    with snapshot_source(Path(sample_csv)) as snapshot:
        snapshot_path = snapshot.path
        assert snapshot_path.exists()
        assert snapshot.fingerprint.startswith("sha256:")
    assert snapshot_path is not None
    assert not snapshot_path.exists()