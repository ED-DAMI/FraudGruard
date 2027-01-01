import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable

from .config import ProducerConfig
from .events import build_event, utc_now
from .publisher import DryRunPublisher, KafkaPublisher
from .replay import delay_seconds
from .source import inspect_dataset, iter_source_rows, snapshot_source


@dataclass
class RunResult:
    source_fingerprint: str
    source_rows: int
    attempted: int
    elapsed_s: float
    delivered: int
    delivery_failed: int
    pending: int
    dry_run_written: int
    stopped: bool
    errors: list[str] = field(default_factory=list)

    @property
    def success(self) -> bool:
        if self.errors or self.delivery_failed or self.pending:
            return False
        if self.dry_run_written:
            return True
        return self.delivered == self.attempted


def _make_publisher(config: ProducerConfig):
    if config.dry_run:
        return DryRunPublisher()
    return KafkaPublisher(
        bootstrap_servers=config.bootstrap_servers or "",
        topic=config.topic,
        delivery_timeout_s=config.flush_timeout_s,
    )


def run_producer(
    config: ProducerConfig,
    publisher_factory: Callable[[ProducerConfig], object] | None = None,
    wait_fn: Callable[[float], bool] | None = None,
    now_fn: Callable = utc_now,
    stop_event: threading.Event | None = None,
) -> RunResult:
    config.validate()
    started = time.monotonic()
    with snapshot_source(Path(config.source)) as snapshot:
        metadata = inspect_dataset(
            snapshot.path, fingerprint=snapshot.fingerprint
        )
        stop_event = stop_event or threading.Event()
        if wait_fn is None:
            wait_fn = stop_event.wait
        publisher = (publisher_factory or _make_publisher)(config)
        attempted = 0
        stopped = False
        errors: list[str] = []
        previous_step = None

        try:
            for row in iter_source_rows(snapshot.path):
                if config.limit is not None and attempted >= config.limit:
                    break
                if stop_event.is_set():
                    stopped = True
                    break
                delay = delay_seconds(previous_step, row.step, config.speed)
                if delay and wait_fn(delay):
                    stopped = True
                    break
                attempted += 1
                event = build_event(
                    row=row,
                    dataset_fingerprint=metadata.fingerprint,
                    sent_at=now_fn(),
                    event_time_anchor=config.event_time_anchor,
                )
                publisher.send(event, key=row.sender)
                previous_step = row.step
        except Exception as exc:
            errors.append(str(exc))
        finally:
            try:
                pending = publisher.flush(config.flush_timeout_s)
            except Exception as exc:
                pending = getattr(publisher.metrics, "pending", 0)
                errors.append(f"flush failed: {exc}")

        metrics = publisher.metrics
        return RunResult(
            source_fingerprint=metadata.fingerprint,
            source_rows=metadata.row_count,
            attempted=attempted,
            elapsed_s=time.monotonic() - started,
            delivered=metrics.delivered,
            delivery_failed=metrics.delivery_failed,
            pending=pending,
            dry_run_written=metrics.dry_run_written,
            stopped=stopped,
            errors=errors + list(metrics.errors),
        )
