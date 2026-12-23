"""Thin wrapper around confluent_kafka.Producer."""

from __future__ import annotations

import json
import logging
from collections.abc import Callable
from typing import Any

from confluent_kafka import KafkaError, Message, Producer

log = logging.getLogger(__name__)


class KafkaSink:
    def __init__(self, bootstrap_servers: str, client_id: str = "ecobici-producer",
                 delivery_timeout_ms: int = 120_000):
        self._producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "client.id": client_id,
                # No duplicates or reordering per partition when the client retries
                "enable.idempotence": True,
                "acks": "all",
                "compression.type": "lz4",
                "linger.ms": 50,
                "batch.num.messages": 1000,
                "delivery.timeout.ms": delivery_timeout_ms,
            }
        )
        self.delivered = 0
        self.failed = 0

    def _on_delivery(self, err: KafkaError | None, msg: Message) -> None:
        if err is not None:
            self.failed += 1
            log.error("Delivery to %s failed: %s", msg.topic(), err)
        else:
            self.delivered += 1

    def send(
        self,
        topic: str,
        key: str | None,
        value: dict[str, Any],
        on_result: Callable[[bool], None] | None = None,
    ) -> None:
        """Queue a message. on_result(True/False) runs once Kafka confirms or rejects it."""
        def _callback(err: KafkaError | None, msg: Message) -> None:
            self._on_delivery(err, msg)
            if on_result is not None:
                on_result(err is None)

        data = json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        while True:
            try:
                self._producer.produce(
                    topic,
                    key=key.encode("utf-8") if key else None,
                    value=data,
                    on_delivery=_callback,
                )
                break
            except BufferError:
                # Local queue is full: let messages drain and try again
                self._producer.poll(0.5)
        self._producer.poll(0)

    def poll(self) -> None:
        """Run the callbacks of messages already confirmed or rejected, without waiting."""
        self._producer.poll(0)

    def flush(self, timeout: float = 30.0) -> int:
        return self._producer.flush(timeout)
