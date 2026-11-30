"""Punto de entrada ejecutable del microservicio lakehouse_exporter."""

from __future__ import annotations

import logging
import signal
from types import FrameType

from lakehouse_exporter.config import ExporterConfig
from lakehouse_exporter.databricks_uploader import DatabricksVolumeUploader
from lakehouse_exporter.kafka_source import KafkaTelemetrySource
from lakehouse_exporter.mission_tracker import MissionTracker
from lakehouse_exporter.parquet_writer import ParquetBatchWriter
from lakehouse_exporter.service import LakehouseExporterService


def configure_logging() -> None:
    """Configura el formato estructurado estándar de logs del servicio."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )


def build_service(config: ExporterConfig) -> LakehouseExporterService:
    """Construye el grafo de dependencias del exportador Lakehouse."""
    source = KafkaTelemetrySource(
        bootstrap_servers=config.kafka_bootstrap_servers,
        topic=config.kafka_topic,
        group_id=config.kafka_group_id,
        auto_offset_reset=config.kafka_auto_offset_reset,
    )
    writer = ParquetBatchWriter(spool_dir=config.local_spool_dir)
    uploader = DatabricksVolumeUploader(config=config)
    mission_tracker = MissionTracker(
        state_dir=config.local_spool_dir,
        mission_id_override=config.mission_id_override,
    )
    return LakehouseExporterService(
        config=config,
        source=source,
        writer=writer,
        uploader=uploader,
        mission_tracker=mission_tracker,
    )


def main() -> None:
    """Inicializa configuración, registra señales del sistema y arranca el servicio."""
    configure_logging()
    config = ExporterConfig.from_env()
    service = build_service(config)

    def handle_shutdown(signum: int, _frame: FrameType | None) -> None:
        """Detiene el servicio de forma controlada ante SIGINT o SIGTERM."""
        logging.getLogger(__name__).info("Recibida señal %s.", signum)
        service.stop()

    signal.signal(signal.SIGINT, handle_shutdown)
    signal.signal(signal.SIGTERM, handle_shutdown)

    service.start()


if __name__ == "__main__":
    main()
