from __future__ import annotations

import json
import re
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone


_TRIGGER_PATTERN = re.compile(r"^([1-9][0-9]*)\s+(milliseconds?|seconds?|minutes?|hours?)$")


@dataclass(frozen=True)
class StreamConfig:
    bootstrap_servers: str
    checkpoint_location: str
    topic: str = "transactions"
    starting_offsets: str = "earliest"
    trigger_interval: str = "5 seconds"
    valid_output: str = "console"
    quarantine_output: str = "console"
    event_time_anchor: datetime | None = None

    @property
    def valid_checkpoint_location(self) -> str:
        return self.checkpoint_location.rstrip("/\\") + "/valid"

    @property
    def quarantine_checkpoint_location(self) -> str:
        return self.checkpoint_location.rstrip("/\\") + "/quarantine"

    def validate(self) -> None:
        if not self.bootstrap_servers.strip():
            raise ValueError("Kafka bootstrap servers are required")
        if not self.topic.strip():
            raise ValueError("Kafka topic must not be empty")
        if not self.checkpoint_location.strip():
            raise ValueError("a checkpoint root is required")
        if not _TRIGGER_PATTERN.fullmatch(self.trigger_interval.strip()):
            raise ValueError(
                "trigger interval must be a positive number of milliseconds, seconds, minutes or hours"
            )
        self._validate_starting_offsets()
        self._validate_output(self.valid_output, "valid")
        self._validate_output(self.quarantine_output, "quarantine")
        valid_path = self._json_output_path(self.valid_output)
        quarantine_path = self._json_output_path(self.quarantine_output)
        if valid_path is not None and valid_path == quarantine_path:
            raise ValueError("valid and quarantine outputs must use different paths")
        if self.event_time_anchor is not None:
            anchor = self.event_time_anchor
            if anchor.tzinfo is None or anchor.utcoffset() != timedelta(0):
                raise ValueError("event-time anchor must be timezone-aware UTC")
            if anchor.minute or anchor.second or anchor.microsecond:
                raise ValueError("event-time anchor must align to an hour boundary")

    def _validate_starting_offsets(self) -> None:
        if self.starting_offsets in {"earliest", "latest"}:
            return
        try:
            offsets = json.loads(self.starting_offsets)
        except json.JSONDecodeError as exc:
            raise ValueError(
                "starting offsets must be earliest, latest or a Kafka offset JSON object"
            ) from exc
        if not isinstance(offsets, dict) or not offsets:
            raise ValueError("starting-offset JSON must contain topic partitions")
        for topic, partitions in offsets.items():
            if not isinstance(topic, str) or not isinstance(partitions, dict) or not partitions:
                raise ValueError("starting-offset JSON must map topics to partition offsets")
            for partition, offset in partitions.items():
                if not partition.isdecimal() or not isinstance(offset, int) or isinstance(offset, bool) or offset < -2:
                    raise ValueError("starting-offset JSON contains an invalid partition or offset")

    @staticmethod
    def _json_output_path(destination: str) -> str | None:
        if destination.startswith("json:"):
            return destination[len("json:") :].rstrip("/\\")
        return None

    @classmethod
    def _validate_output(cls, destination: str, label: str) -> None:
        if destination == "console":
            return
        path = cls._json_output_path(destination)
        if path is None or not path.strip():
            raise ValueError(f"{label} output must be console or json:<path>")


def parse_utc_anchor(value: str | None) -> datetime | None:
    if value is None:
        return None
    normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
    try:
        anchor = datetime.fromisoformat(normalized)
    except ValueError as exc:
        raise ValueError("event-time anchor must be an ISO-8601 UTC timestamp") from exc
    if anchor.tzinfo is None or anchor.utcoffset() != timedelta(0):
        raise ValueError("event-time anchor must include a UTC timezone")
    if anchor.minute or anchor.second or anchor.microsecond:
        raise ValueError("event-time anchor must align to an hour boundary")
    return anchor.astimezone(timezone.utc)
