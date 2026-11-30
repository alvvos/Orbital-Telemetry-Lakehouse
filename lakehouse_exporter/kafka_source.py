"""Abstracción e implementación de consumo desacoplado desde Kafka para telemetria.procesada."""

from __future__ import annotations

import json
import logging
from typing import Protocol

from kafka import KafkaConsumer
from pydantic import ValidationError

from lakehouse_exporter.contracts import ProcessedTelemetryEvent

logger = logging.getLogger(__name__)


class TelemetrySource(Protocol):
    """Interfaz de lectura de eventos validados de telemetría procesada."""

    def poll_events(self, timeout_ms: int, max_records: int) -> list[ProcessedTelemetryEvent]:
        """Obtiene un lote de eventos validados sin bloquear indefinidamente."""

    def commit(self) -> None:
        """Confirma los offsets procesados tras persistir el micro-lote."""

    def close(self) -> None:
        """Libera los recursos de conexión de la fuente."""


class KafkaTelemetrySource:
    """Consumidor Kafka con group_id dedicado y commit manual para el exportador Lakehouse."""

    def __init__(
        self,
        bootstrap_servers: str,
        topic: str,
        group_id: str,
        auto_offset_reset: str = "latest",
    ) -> None:
        """Inicializa el consumidor Kafka sin auto-commit para garantizar entrega at-least-once."""
        self._consumer = KafkaConsumer(
            topic,
            bootstrap_servers=[bootstrap_servers],
            group_id=group_id,
            auto_offset_reset=auto_offset_reset,
            enable_auto_commit=False,
            value_deserializer=lambda raw: json.loads(raw.decode("utf-8")),
        )

    def poll_events(self, timeout_ms: int, max_records: int) -> list[ProcessedTelemetryEvent]:
        """Recupera y valida mensajes disponibles contra ProcessedTelemetryEvent."""
        records_by_partition = self._consumer.poll(
            timeout_ms=timeout_ms, max_records=max_records
        )
        events: list[ProcessedTelemetryEvent] = []
        for partition_records in records_by_partition.values():
            for record in partition_records:
                try:
                    event = ProcessedTelemetryEvent.model_validate(record.value)
                    events.append(event)
                except (ValidationError, TypeError, ValueError) as exc:
                    logger.warning(
                        "Evento descartado por incumplir contrato ProcessedTelemetryEvent: %s",
                        exc,
                    )
        return events

    def commit(self) -> None:
        """Confirma de forma síncrona los offsets consumidos hasta el último lote persistido."""
        self._consumer.commit()

    def close(self) -> None:
        """Cierra ordenadamente la conexión con el broker Kafka."""
        self._consumer.close()
