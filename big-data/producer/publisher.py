import json
import sys
import time
from typing import TextIO

from .metrics import DeliveryMetrics


class PublishError(RuntimeError):
    pass


class DryRunPublisher:
    def __init__(self, stream: TextIO | None = None) -> None:
        self.stream = stream or sys.stdout
        self.metrics = DeliveryMetrics()

    def send(self, event: dict[str, object], key: str) -> None:
        del key
        line = json.dumps(event, ensure_ascii=False, separators=(",", ":"))
        print(line, file=self.stream)
        self.metrics.dry_run_written += 1

    def flush(self, timeout_s: float) -> int:
        del timeout_s
        self.metrics.pending = 0
        return 0


class KafkaPublisher:
    """Confluent/librdkafka adapter. Kafka is imported only for live publishing."""

    def __init__(
        self,
        bootstrap_servers: str,
        topic: str,
        delivery_timeout_s: float = 30.0,
        producer: object | None = None,
    ) -> None:
        self.topic = topic
        self.delivery_timeout_s = delivery_timeout_s
        self.metrics = DeliveryMetrics()
        if producer is None:
            try:
                from confluent_kafka import Producer
            except ImportError as exc:
                raise PublishError(
                    "live publishing requires the optional confluent-kafka dependency"
                ) from exc
            producer = Producer(
                {
                    "bootstrap.servers": bootstrap_servers,
                    "client.id": "fraudguard-paysim-producer",
                    "acks": "all",
                    "enable.idempotence": True,
                    "message.timeout.ms": int(delivery_timeout_s * 1000),
                }
            )
        self._producer = producer

    def _delivery_callback(self, error: object | None, message: object) -> None:
        del message
        self.metrics.on_delivery(error)

    def send(self, event: dict[str, object], key: str) -> None:
        value = json.dumps(
            event, ensure_ascii=False, separators=(",", ":")
        ).encode("utf-8")
        key_bytes = key.encode("utf-8")
        deadline = time.monotonic() + self.delivery_timeout_s
        while True:
            try:
                self._producer.produce(
                    self.topic,
                    key=key_bytes,
                    value=value,
                    callback=self._delivery_callback,
                )
                self.metrics.enqueued += 1
                break
            except BufferError as exc:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    message = "producer queue stayed full until delivery timeout"
                    self.metrics.record_failure(message)
                    raise PublishError(message) from exc
                self._producer.poll(min(0.1, remaining))
            except Exception as exc:
                self.metrics.record_failure(str(exc))
                raise PublishError(f"could not enqueue Kafka message: {exc}") from exc
        self._producer.poll(0)

    def flush(self, timeout_s: float) -> int:
        try:
            pending = int(self._producer.flush(timeout_s))
        except Exception as exc:
            self.metrics.record_failure(f"flush failed: {exc}")
            pending = max(0, self.metrics.enqueued - self.metrics.delivered - self.metrics.delivery_failed)
        self.metrics.pending = pending
        return pending
