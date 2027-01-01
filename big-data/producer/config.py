import math
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path


@dataclass(frozen=True)
class ProducerConfig:
    source: Path
    bootstrap_servers: str | None = None
    topic: str = "transactions"
    speed: float = 3600.0
    limit: int | None = None
    event_time_anchor: datetime | None = None
    flush_timeout_s: float = 30.0
    dry_run: bool = False

    def validate(self) -> None:
        if not math.isfinite(self.speed) or self.speed <= 0:
            raise ValueError("speed must be greater than zero")
        if self.limit is not None and self.limit <= 0:
            raise ValueError("limit must be a positive integer")
        if not math.isfinite(self.flush_timeout_s) or self.flush_timeout_s <= 0:
            raise ValueError("flush timeout must be greater than zero")
        if not self.topic.strip():
            raise ValueError("topic must not be empty")
        if not self.dry_run and not self.bootstrap_servers:
            raise ValueError("--bootstrap-servers is required unless --dry-run is used")
