"""Orquestador principal del microservicio desacoplado lakehouse_exporter."""

from __future__ import annotations

import logging
import time
from typing import Any, Callable

from lakehouse_exporter.config import ExporterConfig
from lakehouse_exporter.contracts import ProcessedTelemetryEvent, flatten_telemetry_event
from lakehouse_exporter.databricks_uploader import VolumeUploader
from lakehouse_exporter.kafka_source import TelemetrySource
from lakehouse_exporter.mission_tracker import MissionTracker
from lakehouse_exporter.parquet_writer import BatchWriter

logger = logging.getLogger(__name__)


class LakehouseExporterService:
    """Coordina lectura de Kafka, agrupado en micro-lotes Parquet y subida tolerante a fallos."""

    def __init__(
        self,
        config: ExporterConfig,
        source: TelemetrySource,
        writer: BatchWriter,
        uploader: VolumeUploader,
        mission_tracker: MissionTracker,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        """Inyecta todas las dependencias siguiendo inversión de dependencias (DIP)."""
        self._config = config
        self._source = source
        self._writer = writer
        self._uploader = uploader
        self._mission_tracker = mission_tracker
        self._clock = clock
        self._running = False
        self._buffer: list[dict[str, Any]] = []
        self._buffer_mission_id: str | None = None
        self._last_flush_ts: float = self._clock()

    def process_events(self, events: list[ProcessedTelemetryEvent]) -> int:
        """Aplana eventos, gestiona cambios de misión y dispara flushes por tamaño o tiempo."""
        flushed_batches = 0
        total_events = len(events)
        for idx, event in enumerate(events):
            is_last_in_poll = idx == total_events - 1
            mission_id = self._mission_tracker.resolve_mission_id(
                mission_time=event.mission_time,
                event_timestamp=event.timestamp,
            )
            if (
                self._buffer
                and self._buffer_mission_id is not None
                and mission_id != self._buffer_mission_id
            ):
                if self.flush_buffer(commit_offsets=False):
                    flushed_batches += 1

            self._buffer_mission_id = mission_id
            self._buffer.append(flatten_telemetry_event(event, mission_id))

            if len(self._buffer) >= self._config.batch_size:
                if self.flush_buffer(commit_offsets=is_last_in_poll):
                    flushed_batches += 1

        elapsed = self._clock() - self._last_flush_ts
        if self._buffer and elapsed >= self._config.flush_interval_seconds:
            if self.flush_buffer(commit_offsets=True):
                flushed_batches += 1

        return flushed_batches

    def flush_buffer(self, commit_offsets: bool = True) -> bool:
        """Persiste el buffer actual en Parquet, confirma offsets si procede y sube el lote."""
        if not self._buffer or self._buffer_mission_id is None:
            return False

        artifact = self._writer.write_batch(self._buffer, self._buffer_mission_id)
        if commit_offsets:
            self._source.commit()
        logger.info(
            "Micro-lote Parquet generado (%d eventos, misión %s): %s",
            artifact.row_count,
            artifact.mission_id,
            artifact.relative_path,
        )

        self._buffer.clear()
        self._last_flush_ts = self._clock()

        uploaded = self._uploader.upload_artifact(artifact)
        if uploaded:
            self._uploader.drain_spool(self._config.local_spool_dir)
        return True

    def start(self) -> None:
        """Inicia el bucle continuo de exportación hasta recibir señal de parada."""
        self._running = True
        self._last_flush_ts = self._clock()
        logger.info(
            "Lakehouse exporter iniciado (topic=%s, group=%s, batch=%d, interval=%.1fs).",
            self._config.kafka_topic,
            self._config.kafka_group_id,
            self._config.batch_size,
            self._config.flush_interval_seconds,
        )

        try:
            drained = self._uploader.drain_spool(self._config.local_spool_dir)
            if drained > 0:
                logger.info("Drenados %d ficheros Parquet pendientes del spool.", drained)

            while self._running:
                events = self._source.poll_events(
                    timeout_ms=self._config.poll_timeout_ms,
                    max_records=self._config.batch_size,
                )
                self.process_events(events)
        finally:
            self.flush_buffer()
            self._source.close()
            logger.info("Lakehouse exporter detenido ordenadamente.")

    def stop(self) -> None:
        """Solicita la finalización controlada del bucle de exportación."""
        if self._running:
            logger.info("Señal de parada recibida en Lakehouse exporter...")
            self._running = False
