"""Configuración tipada e inmutable del servicio lakehouse_exporter desde variables de entorno."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


def _parse_bool(raw: str | None, default: bool) -> bool:
    """Convierte una cadena de entorno en booleano de forma segura."""
    if raw is None or not raw.strip():
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _parse_int(raw: str | None, default: int, minimum: int) -> int:
    """Convierte una cadena de entorno en entero validando un umbral mínimo."""
    value = default if raw is None or not raw.strip() else int(raw.strip())
    if value < minimum:
        raise ValueError(f"El parámetro entero debe ser >= {minimum}, recibido {value}.")
    return value


def _parse_float(raw: str | None, default: float, minimum: float) -> float:
    """Convierte una cadena de entorno en flotante validando un umbral mínimo."""
    value = default if raw is None or not raw.strip() else float(raw.strip())
    if value < minimum:
        raise ValueError(f"El parámetro decimal debe ser >= {minimum}, recibido {value}.")
    return value


@dataclass(frozen=True)
class ExporterConfig:
    """Parámetros operativos del puente local hacia Databricks Unity Catalog Volume."""

    kafka_bootstrap_servers: str
    kafka_topic: str
    kafka_group_id: str
    kafka_auto_offset_reset: str
    databricks_host: str | None
    databricks_token: str | None
    databricks_volume_path: str | None
    exporter_enabled: bool
    mission_id_override: str | None
    batch_size: int
    flush_interval_seconds: float
    local_spool_dir: Path
    keep_local_copy: bool
    max_retries: int
    retry_base_delay_seconds: float
    poll_timeout_ms: int = 1000

    @property
    def is_databricks_configured(self) -> bool:
        """Indica si el exportador dispone de credenciales y ruta de Volume válidas."""
        return bool(
            self.exporter_enabled
            and self.databricks_host
            and self.databricks_token
            and self.databricks_volume_path
        )

    @classmethod
    def from_env(cls) -> ExporterConfig:
        """Construye la configuración leyendo exclusivamente variables de entorno."""
        host = (os.getenv("DATABRICKS_HOST") or "").strip() or None
        token = (os.getenv("DATABRICKS_TOKEN") or "").strip() or None
        volume_path = (os.getenv("DATABRICKS_VOLUME_PATH") or "").strip().rstrip("/") or None
        mission_override = (os.getenv("EXPORTER_MISSION_ID") or "").strip() or None
        spool_raw = (os.getenv("EXPORTER_LOCAL_SPOOL_DIR") or "/tmp/lakehouse_spool").strip()

        return cls(
            kafka_bootstrap_servers=(
                os.getenv("KAFKA_BOOTSTRAP_SERVERS") or "localhost:9092"
            ).strip(),
            kafka_topic=(os.getenv("KAFKA_TOPIC") or "telemetria.procesada").strip(),
            kafka_group_id=(os.getenv("KAFKA_GROUP_ID") or "lakehouse_exporter_group").strip(),
            kafka_auto_offset_reset=(os.getenv("KAFKA_AUTO_OFFSET_RESET") or "latest").strip(),
            databricks_host=host,
            databricks_token=token,
            databricks_volume_path=volume_path,
            exporter_enabled=_parse_bool(os.getenv("EXPORTER_ENABLED"), default=True),
            mission_id_override=mission_override,
            batch_size=_parse_int(os.getenv("EXPORTER_BATCH_SIZE"), default=200, minimum=1),
            flush_interval_seconds=_parse_float(
                os.getenv("EXPORTER_FLUSH_INTERVAL_SECONDS"), default=30.0, minimum=1.0
            ),
            local_spool_dir=Path(spool_raw),
            keep_local_copy=_parse_bool(os.getenv("EXPORTER_KEEP_LOCAL_COPY"), default=False),
            max_retries=_parse_int(os.getenv("EXPORTER_MAX_RETRIES"), default=5, minimum=1),
            retry_base_delay_seconds=_parse_float(
                os.getenv("EXPORTER_RETRY_BASE_DELAY_SECONDS"), default=2.0, minimum=0.1
            ),
            poll_timeout_ms=_parse_int(
                os.getenv("EXPORTER_POLL_TIMEOUT_MS"), default=1000, minimum=100
            ),
        )
