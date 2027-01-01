import csv
import sys
from pathlib import Path

import pytest


REPOSITORY = Path(__file__).resolve().parents[3]
BIG_DATA = REPOSITORY / "big-data"
sys.path.insert(0, str(BIG_DATA))

from producer.source import PAYSIM_HEADER  # noqa: E402


def make_record(
    step: int = 1,
    amount: str = "10.25",
    sender: str = "C100",
    recipient: str = "C200",
    is_fraud: str = "0",
) -> list[str]:
    return [
        str(step),
        "TRANSFER",
        amount,
        sender,
        "100.00",
        "89.75",
        recipient,
        "0.00",
        "10.25",
        is_fraud,
        "0",
    ]


def write_csv(path: Path, records, header=PAYSIM_HEADER) -> Path:
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle, lineterminator="\n")
        writer.writerow(header)
        writer.writerows(records)
    return path


@pytest.fixture
def sample_csv(tmp_path):
    return write_csv(
        tmp_path / "synthetic_paysim.csv",
        [
            make_record(step=1, sender="C100"),
            make_record(step=1, sender="C100", amount="10.25"),
            make_record(step=3, sender="C300", recipient="C400"),
        ],
    )
