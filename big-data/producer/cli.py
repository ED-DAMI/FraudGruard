import argparse
import json
import os
import signal
import sys
import threading
from pathlib import Path

from .config import ProducerConfig
from .events import parse_utc_anchor
from .runner import run_producer
from .source import SourceValidationError


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="fraudguard-producer",
        description="Replay a validated PaySim CSV as versioned Kafka transaction events.",
    )
    parser.add_argument("source", type=Path, help="path to the PaySim CSV")
    parser.add_argument(
        "--bootstrap-servers",
        default=os.environ.get("FRAUDGUARD_KAFKA_BOOTSTRAP_SERVERS"),
        help="Kafka bootstrap servers; required for live publishing",
    )
    parser.add_argument(
        "--topic",
        default=os.environ.get("FRAUDGUARD_KAFKA_TOPIC", "transactions"),
        help="Kafka topic (default: transactions)",
    )
    parser.add_argument(
        "--speed",
        type=float,
        default=3600.0,
        help="simulated hours per wall-clock hour (3600 means one step per second)",
    )
    parser.add_argument(
        "--limit", type=int, help="maximum number of transactions to publish"
    )
    parser.add_argument(
        "--event-time-anchor",
        help="synthetic UTC hour boundary for step 1, e.g. 2025-01-01T00:00:00Z",
    )
    parser.add_argument(
        "--flush-timeout",
        type=float,
        default=30.0,
        help="seconds to wait for final Kafka delivery callbacks",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="write JSON events to stdout without connecting to Kafka",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        anchor = parse_utc_anchor(args.event_time_anchor) if args.event_time_anchor else None
        config = ProducerConfig(
            source=args.source,
            bootstrap_servers=args.bootstrap_servers,
            topic=args.topic,
            speed=args.speed,
            limit=args.limit,
            event_time_anchor=anchor,
            flush_timeout_s=args.flush_timeout,
            dry_run=args.dry_run,
        )
        config.validate()
    except ValueError as exc:
        print(f"configuration error: {exc}", file=sys.stderr)
        return 2

    stop_event = threading.Event()
    old_handlers = {}

    def request_stop(signum, frame) -> None:
        del signum, frame
        stop_event.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        old_handlers[sig] = signal.getsignal(sig)
        signal.signal(sig, request_stop)
    try:
        result = run_producer(config, stop_event=stop_event)
    except SourceValidationError as exc:
        print(f"source validation failed: {exc}", file=sys.stderr)
        return 2
    except Exception as exc:
        print(f"producer failed: {exc}", file=sys.stderr)
        return 1
    finally:
        for sig, handler in old_handlers.items():
            signal.signal(sig, handler)

    summary = {
        "source_fingerprint": result.source_fingerprint,
        "source_rows": result.source_rows,
        "attempted": result.attempted,
        "elapsed_seconds": round(result.elapsed_s, 3),
        "delivered": result.delivered,
        "delivery_failed": result.delivery_failed,
        "pending": result.pending,
        "dry_run_written": result.dry_run_written,
        "stopped": result.stopped,
        "errors": result.errors,
    }
    print(json.dumps(summary, ensure_ascii=False), file=sys.stderr)
    if result.stopped:
        return 130
    return 0 if result.success else 1
