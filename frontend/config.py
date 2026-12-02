"""Configuración tipada del servicio frontend mediante variables de entorno."""

from __future__ import annotations

import os
import re
import secrets
from dataclasses import dataclass
from pathlib import Path

UC_IDENTIFIER_PATTERN: re.Pattern[str] = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _parse_bool(raw_value: str | None, default: bool) -> bool:
    """Convierte una cadena de entorno en booleano de forma explícita."""
    if raw_value is None:
        return default
    normalized = raw_value.strip().lower()
    if normalized in {"1", "true", "yes", "on"}:
        return True
    if normalized in {"0", "false", "no", "off"}:
        return False
    return default


def _validate_uc_identifier(value: str, field_name: str) -> str:
    """Valida que un identificador de Unity Catalog contenga únicamente caracteres seguros."""
    cleaned = value.strip()
    if not UC_IDENTIFIER_PATTERN.match(cleaned):
        raise ValueError(
            f"Identificador Unity Catalog inválido para '{field_name}': '{cleaned}'."
        )
    return cleaned


@dataclass(frozen=True)
class FrontendConfig:
    """Parámetros de ejecución para Kafka, histórico SQLite, control de vuelo y Databricks."""

    host: str
    port: int
    kafka_bootstrap_servers: str
    kafka_processed_topic: str
    kafka_raw_topic: str
    kafka_group_id: str
    kafka_auto_offset_reset: str
    sqlite_db_path: Path
    csrf_secret: str
    csrf_enabled: bool
    databricks_host: str
    databricks_token: str
    databricks_catalog: str
    databricks_schema: str
    databricks_model_name: str
    databricks_mlflow_experiment: str
    databricks_warehouse_id: str
    history_sample_stride: int
    live_buffer_size: int
    enable_kafka_consumer: bool
    ingestion_control_url: str = ""

    @property
    def is_databricks_configured(self) -> bool:
        """Indica si existen host y token de Databricks válidos para consultas remotas."""
        return bool(self.databricks_host and self.databricks_token)

    @property
    def full_schema(self) -> str:
        """Devuelve el esquema cualificado de Unity Catalog."""
        return f"{self.databricks_catalog}.{self.databricks_schema}"

    @property
    def registered_model_full_name(self) -> str:
        """Devuelve el nombre de tres niveles del modelo en Unity Catalog Model Registry."""
        return f"{self.full_schema}.{self.databricks_model_name}"

    @property
    def gold_summary_table(self) -> str:
        """Devuelve la tabla Delta Gold de resúmenes de misión."""
        return f"{self.full_schema}.gold_mission_summary"

    @property
    def gold_predictions_table(self) -> str:
        """Devuelve la tabla Delta Gold de predicciones de anomalías."""
        return f"{self.full_schema}.gold_anomaly_predictions"

    @classmethod
    def from_env(cls) -> FrontendConfig:
        """Construye la configuración validada leyendo exclusivamente variables de entorno."""
        port = int(os.getenv("FRONTEND_PORT", "8000"))
        if not (1 <= port <= 65535):
            raise ValueError("FRONTEND_PORT debe encontrarse en el rango [1, 65535].")

        stride = int(os.getenv("FRONTEND_HISTORY_SAMPLE_STRIDE", "5"))
        if stride <= 0:
            raise ValueError("FRONTEND_HISTORY_SAMPLE_STRIDE debe ser positivo.")

        buffer_size = int(os.getenv("FRONTEND_LIVE_BUFFER_SIZE", "600"))
        if buffer_size < 10:
            raise ValueError("FRONTEND_LIVE_BUFFER_SIZE debe ser al menos 10.")

        databricks_host = os.getenv("DATABRICKS_HOST", "").strip().rstrip("/")
        databricks_token = os.getenv("DATABRICKS_TOKEN", "").strip()
        if databricks_host.startswith("https://<") or databricks_token.startswith(
            "dapi_replace"
        ):
            databricks_host = ""
            databricks_token = ""

        catalog = _validate_uc_identifier(
            os.getenv("DATABRICKS_CATALOG", "workspace"), "DATABRICKS_CATALOG"
        )
        schema = _validate_uc_identifier(
            os.getenv("DATABRICKS_SCHEMA", "aiops_orbital"), "DATABRICKS_SCHEMA"
        )
        model_name = _validate_uc_identifier(
            os.getenv("DATABRICKS_MODEL_NAME", "orbital_anomaly_detector"),
            "DATABRICKS_MODEL_NAME",
        )

        csrf_secret = os.getenv("FRONTEND_CSRF_SECRET", "").strip()
        if not csrf_secret:
            csrf_secret = secrets.token_urlsafe(32)

        processed_topic = (
            os.getenv("FRONTEND_KAFKA_PROCESSED_TOPIC")
            or os.getenv("KAFKA_TOPIC")
            or "telemetria.procesada"
        ).strip()

        return cls(
            host=os.getenv("FRONTEND_HOST", "0.0.0.0").strip(),
            port=port,
            kafka_bootstrap_servers=os.getenv(
                "KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"
            ).strip(),
            kafka_processed_topic=processed_topic,
            kafka_raw_topic=os.getenv("KAFKA_RAW_TOPIC", "telemetria.raw").strip(),
            kafka_group_id=os.getenv(
                "FRONTEND_KAFKA_GROUP_ID", "frontend_mission_control_group"
            ).strip(),
            kafka_auto_offset_reset=os.getenv(
                "FRONTEND_KAFKA_AUTO_OFFSET_RESET", "latest"
            ).strip(),
            sqlite_db_path=Path(
                os.getenv("FRONTEND_DB_PATH", "/tmp/frontend_data/mission_control.db")
            ),
            csrf_secret=csrf_secret,
            csrf_enabled=_parse_bool(os.getenv("FRONTEND_CSRF_ENABLED"), True),
            databricks_host=databricks_host,
            databricks_token=databricks_token,
            databricks_catalog=catalog,
            databricks_schema=schema,
            databricks_model_name=model_name,
            databricks_mlflow_experiment=os.getenv(
                "DATABRICKS_MLFLOW_EXPERIMENT", "/Shared/aiops_orbital_anomaly_detection"
            ).strip(),
            databricks_warehouse_id=os.getenv("DATABRICKS_WAREHOUSE_ID", "").strip(),
            history_sample_stride=stride,
            live_buffer_size=buffer_size,
            enable_kafka_consumer=_parse_bool(
                os.getenv("FRONTEND_ENABLE_KAFKA_CONSUMER"), True
            ),
            ingestion_control_url=os.getenv(
                "FRONTEND_INGESTION_CONTROL_URL", "http://ingestion:8001"
            ).strip().rstrip("/"),
        )
