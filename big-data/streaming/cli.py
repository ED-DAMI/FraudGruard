from __future__ import annotations

import argparse
import logging
import os
import sys

from .config import StreamConfig, parse_utc_anchor
from .runner import run_streaming_job


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Consume the transactions Kafka topic with Spark Structured Streaming."
    )
    parser.add_argument(
        "--bootstrap-servers",
        default=os.environ.get("FRAUDGUARD_KAFKA_BOOTSTRAP_SERVERS"),
        help="Kafka broker list; can also use FRAUDGUARD_KAFKA_BOOTSTRAP_SERVERS",
    )
    parser.add_argument("--topic", default="transactions")
    parser.add_argument(
        "--starting-offsets",
        default="earliest",
        help="earliest, latest or a JSON topic/partition offset map; only used for a new checkpoint",
    )
    parser.add_argument(
        "--trigger-interval",
        default="5 seconds",
        help="positive Spark processing trigger interval, for example '5 seconds'",
    )
    parser.add_argument(
        "--checkpoint-location",
        required=True,
        help="checkpoint root; the job uses separate valid/ and quarantine/ child paths",
    )
    parser.add_argument(
        "--valid-output",
        default="console",
        help="console or json:<destination path>",
    )
    parser.add_argument(
        "--quarantine-output",
        default="console",
        help="console or json:<destination path>",
    )
    parser.add_argument(
        "--event-time-anchor",
        help="optional UTC hour boundary used to verify the producer's synthetic step mapping",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if not args.bootstrap_servers:
        parser.error(
            "--bootstrap-servers or FRAUDGUARD_KAFKA_BOOTSTRAP_SERVERS is required"
        )
    try:
        config = StreamConfig(
            bootstrap_servers=args.bootstrap_servers,
            topic=args.topic,
            starting_offsets=args.starting_offsets,
            trigger_interval=args.trigger_interval,
            checkpoint_location=args.checkpoint_location,
            valid_output=args.valid_output,
            quarantine_output=args.quarantine_output,
            event_time_anchor=parse_utc_anchor(args.event_time_anchor),
        )
        config.validate()
    except ValueError as exc:
        parser.error(str(exc))

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        run_streaming_job(config)
    except KeyboardInterrupt:
        logging.info("Shutdown requested; stopping Spark streaming queries")
        return 0
    except Exception:
        logging.exception("Spark streaming query failed")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
