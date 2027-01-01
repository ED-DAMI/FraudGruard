import io
import json
import threading
from datetime import datetime, timezone
from pathlib import Path

from producer.config import ProducerConfig
from producer.metrics import DeliveryMetrics
from producer.publisher import DryRunPublisher, KafkaPublisher, PublishError
from producer.runner import run_producer

from conftest import make_record, write_csv


class FakeMessage:
    pass


class FakeProducer:
    def __init__(self, delivery_error=None):
        self.delivery_error = delivery_error
        self.pending = []
        self.calls = []

    def produce(self, topic, key, value, callback):
        self.calls.append((topic, key, value))
        self.pending.append(callback)

    def poll(self, timeout):
        del timeout
        if self.pending:
            callback = self.pending.pop(0)
            callback(self.delivery_error, FakeMessage())

    def flush(self, timeout):
        del timeout
        while self.pending:
            self.poll(0)
        return 0


class CollectingPublisher:
    def __init__(self):
        self.metrics = DeliveryMetrics()
        self.events = []
        self.flush_called = False

    def send(self, event, key):
        self.events.append((event, key))
        self.metrics.enqueued += 1
        self.metrics.delivered += 1

    def flush(self, timeout):
        del timeout
        self.flush_called = True
        return 0


def test_sender_key_and_json_delivery_acknowledgement():
    fake = FakeProducer()
    publisher = KafkaPublisher("unused-in-test", "transactions", producer=fake)
    publisher.send({"id_transaction": "ps1:test"}, key="C100")
    assert fake.calls[0][0] == "transactions"
    assert fake.calls[0][1] == b"C100"
    assert json.loads(fake.calls[0][2])["id_transaction"] == "ps1:test"
    assert publisher.metrics.enqueued == 1
    assert publisher.metrics.delivered == 1
    assert publisher.flush(1) == 0


def test_delivery_callback_failure_is_counted():
    fake = FakeProducer(delivery_error="broker rejected record")
    publisher = KafkaPublisher("unused-in-test", "transactions", producer=fake)
    publisher.send({"id_transaction": "ps1:test"}, key="C100")
    assert publisher.metrics.delivery_failed == 1
    assert publisher.metrics.delivered == 0
    assert "broker rejected" in publisher.metrics.errors[0]


def test_enqueue_failure_is_reported():
    class RejectingProducer:
        def produce(self, *args, **kwargs):
            raise RuntimeError("synthetic delivery failure")

        def poll(self, timeout):
            del timeout

        def flush(self, timeout):
            del timeout
            return 0

    publisher = KafkaPublisher(
        "unused-in-test", "transactions", producer=RejectingProducer()
    )
    try:
        publisher.send({"id_transaction": "ps1:test"}, key="C100")
    except PublishError as exc:
        assert "synthetic delivery failure" in str(exc)
    else:
        raise AssertionError("enqueue failure was not surfaced")
    assert publisher.metrics.delivery_failed == 1


def test_chronological_replay_key_limit_and_no_real_sleep(sample_csv):
    publisher = CollectingPublisher()
    delays = []
    config = ProducerConfig(source=Path(sample_csv), dry_run=True, limit=3, speed=3600)
    result = run_producer(
        config,
        publisher_factory=lambda _: publisher,
        wait_fn=lambda delay: delays.append(delay) or False,
        now_fn=lambda: datetime(2025, 1, 1, tzinfo=timezone.utc),
    )
    assert [event["source_row_number"] for event, _ in publisher.events] == [1, 2, 3]
    assert [key for _, key in publisher.events] == ["C100", "C100", "C300"]
    assert result.attempted == 3
    assert result.delivered == 3
    assert delays == [2.0]
    assert publisher.flush_called


def test_transaction_limit_stops_after_n_records(sample_csv):
    publisher = CollectingPublisher()
    result = run_producer(
        ProducerConfig(source=Path(sample_csv), dry_run=True, limit=2),
        publisher_factory=lambda _: publisher,
        wait_fn=lambda _: False,
    )
    assert result.source_rows == 3
    assert result.attempted == 2


def test_graceful_stop_flushes_pending_messages(sample_csv):
    publisher = CollectingPublisher()
    waits = []

    def cancel_on_wait(delay):
        waits.append(delay)
        return True

    result = run_producer(
        ProducerConfig(source=Path(sample_csv), dry_run=True),
        publisher_factory=lambda _: publisher,
        wait_fn=cancel_on_wait,
    )
    assert result.stopped
    assert result.attempted == 2
    assert waits == [2.0]
    assert publisher.flush_called


def test_dry_run_writes_json_without_kafka(sample_csv):
    stream = io.StringIO()
    publisher = DryRunPublisher(stream)
    result = run_producer(
        ProducerConfig(source=Path(sample_csv), dry_run=True, limit=1),
        publisher_factory=lambda _: publisher,
    )
    event = json.loads(stream.getvalue())
    assert event["contract_version"] == "0.2-draft"
    assert event["id_transaction"].startswith("ps1:")
    assert "isFraud" not in event
    assert result.dry_run_written == 1
    assert result.success

def test_flush_reports_unacknowledged_records():
    class PendingProducer:
        pending = 0

        def produce(self, topic, key, value, callback):
            del topic, key, value, callback
            self.pending += 1

        def poll(self, timeout):
            del timeout

        def flush(self, timeout):
            del timeout
            return self.pending

    publisher = KafkaPublisher(
        "unused-in-test", "transactions", producer=PendingProducer()
    )
    publisher.send({"id_transaction": "ps1:test"}, key="C100")
    assert publisher.flush(0.001) == 1
    assert publisher.metrics.pending == 1


def test_cli_dry_run_emits_event_and_summary(sample_csv, capsys):
    from producer.cli import main

    code = main([str(sample_csv), "--dry-run", "--limit", "1"])
    captured = capsys.readouterr()
    event = json.loads(captured.out)
    summary = json.loads(captured.err)
    assert code == 0
    assert event["id_transaction"].startswith("ps1:")
    assert summary["dry_run_written"] == 1
    assert summary["delivered"] == 0
def test_replaying_same_source_reproduces_event_ids(sample_csv):
    observed_ids = []
    for _ in range(2):
        publisher = CollectingPublisher()
        result = run_producer(
            ProducerConfig(source=Path(sample_csv), dry_run=True),
            publisher_factory=lambda _: publisher,
            wait_fn=lambda _: False,
        )
        assert result.success
        observed_ids.append(
            [event["id_transaction"] for event, _ in publisher.events]
        )
    assert observed_ids[0] == observed_ids[1]
def test_publishing_uses_the_fingerprinted_snapshot_if_original_changes(sample_csv):
    from producer.source import inspect_dataset

    original_metadata = inspect_dataset(Path(sample_csv))
    publisher = CollectingPublisher()

    def mutate_original_and_create_publisher(config):
        write_csv(Path(sample_csv), [make_record(step=1, sender="C999")])
        return publisher

    result = run_producer(
        ProducerConfig(source=Path(sample_csv), dry_run=True),
        publisher_factory=mutate_original_and_create_publisher,
        wait_fn=lambda _: False,
    )
    assert result.success
    assert result.source_fingerprint == original_metadata.fingerprint
    assert publisher.events[0][0]["nameOrig"] == "C100"


def test_publisher_factory_oserror_is_not_mislabeled_as_snapshot_failure(sample_csv):
    def fail_to_create_publisher(_):
        raise OSError("synthetic broker setup failure")

    try:
        run_producer(
            ProducerConfig(source=Path(sample_csv), dry_run=True),
            publisher_factory=fail_to_create_publisher,
        )
    except OSError as exc:
        assert "synthetic broker setup failure" in str(exc)
    else:
        raise AssertionError("publisher setup failure was swallowed")
