import sys
from datetime import datetime, timezone
from pathlib import Path


BIG_DATA = Path(__file__).resolve().parents[2]
if str(BIG_DATA) not in sys.path:
    sys.path.insert(0, str(BIG_DATA))


def build_producer_event():
    from producer.events import build_event
    from producer.source import SourceRow

    row = SourceRow(
        source_row_number=1,
        step=1,
        transaction_type="TRANSFER",
        amount="10.2500",
        sender="C100",
        recipient="C200",
    )
    return build_event(
        row=row,
        dataset_fingerprint="sha256:" + "a" * 64,
        sent_at=datetime(2025, 1, 1, 0, 1, 2, tzinfo=timezone.utc),
        event_time_anchor=datetime(2025, 1, 1, 0, tzinfo=timezone.utc),
    )
