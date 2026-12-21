"""Envoltura delgada sobre confluent_kafka.Producer."""

from __future__ import annotations

import json
import logging
from typing import Any

from confluent_kafka import KafkaError, Message, Producer

log = logging.getLogger(__name__)


class KafkaSink:
    def __init__(self, bootstrap_servers: str, client_id: str = "ecobici-producer"):
        self._producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "client.id": client_id,
                # Entrega exactly-once por partición desde el productor
                "enable.idempotence": True,
                "acks": "all",
                "compression.type": "lz4",
                "linger.ms": 50,
                "batch.num.messages": 1000,
                "delivery.timeout.ms": 120000,
            }
        )
        self.delivered = 0
        self.failed = 0

    def _on_delivery(self, err: KafkaError | None, msg: Message) -> None:
        if err is not None:
            self.failed += 1
            log.error("Fallo al entregar a %s: %s", msg.topic(), err)
        else:
            self.delivered += 1

    def send(self, topic: str, key: str | None, value: dict[str, Any]) -> None:
        data = json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        while True:
            try:
                self._producer.produce(
                    topic,
                    key=key.encode("utf-8") if key else None,
                    value=data,
                    on_delivery=self._on_delivery,
                )
                break
            except BufferError:
                # Cola local llena: deja salir mensajes y reintenta
                self._producer.poll(0.5)
        self._producer.poll(0)

    def flush(self, timeout: float = 30.0) -> int:
        return self._producer.flush(timeout)
