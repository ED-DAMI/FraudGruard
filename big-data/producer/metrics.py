from dataclasses import dataclass, field


@dataclass
class DeliveryMetrics:
    enqueued: int = 0
    delivered: int = 0
    delivery_failed: int = 0
    dry_run_written: int = 0
    pending: int = 0
    errors: list[str] = field(default_factory=list)

    def record_failure(self, message: str) -> None:
        self.delivery_failed += 1
        if len(self.errors) < 20:
            self.errors.append(message)

    def on_delivery(self, error: object | None) -> None:
        if error is None:
            self.delivered += 1
        else:
            self.record_failure(str(error))
