"""Configuración parametrizada del Lakehouse Medallion y MLflow en Unity Catalog."""

from __future__ import annotations

import argparse
import os
import re
from dataclasses import dataclass
from typing import Sequence

UC_IDENTIFIER_PATTERN: re.Pattern[str] = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _validate_uc_identifier(value: str, field_name: str) -> str:
    """Valida que un identificador de Unity Catalog sea alfanumérico seguro para SQL."""
    cleaned = value.strip()
    if not UC_IDENTIFIER_PATTERN.match(cleaned):
        raise ValueError(
            f"Identificador Unity Catalog inválido para '{field_name}': '{cleaned}'."
        )
    return cleaned


@dataclass(frozen=True)
class LakehouseConfig:
    """Rutas de Unity Catalog Volumes, nombres de tablas Delta y parámetros MLflow."""

    catalog: str
    schema: str
    volume_path: str
    checkpoint_volume_path: str
    mlflow_experiment_name: str
    window_seconds: float = 5.0

    @property
    def full_schema(self) -> str:
        """Devuelve el identificador cualificado catálogo.esquema."""
        return f"{self.catalog}.{self.schema}"

    @property
    def bronze_table(self) -> str:
        """Nombre completo de la tabla Delta Bronze."""
        return f"{self.full_schema}.bronze_telemetry"

    @property
    def silver_table(self) -> str:
        """Nombre completo de la tabla Delta Silver."""
        return f"{self.full_schema}.silver_telemetry"

    @property
    def gold_features_table(self) -> str:
        """Nombre completo de la feature table Gold por ventanas temporales."""
        return f"{self.full_schema}.gold_flight_window_features"

    @property
    def gold_mission_summary_table(self) -> str:
        """Nombre completo de la tabla Gold de KPIs por misión."""
        return f"{self.full_schema}.gold_mission_summary"

    @property
    def gold_predictions_table(self) -> str:
        """Nombre completo de la tabla Gold de puntuaciones de anomalías."""
        return f"{self.full_schema}.gold_anomaly_predictions"

    @property
    def registered_model_name(self) -> str:
        """Nombre de tres niveles del modelo en MLflow Unity Catalog Registry."""
        return f"{self.full_schema}.orbital_anomaly_detector"

    @property
    def bronze_schema_location(self) -> str:
        """Ubicación de evolución de esquema para Auto Loader dentro del Volume."""
        return f"{self.checkpoint_volume_path.rstrip('/')}/bronze_schema"

    @property
    def bronze_checkpoint_location(self) -> str:
        """Ubicación del checkpoint estructurado de Auto Loader dentro del Volume."""
        return f"{self.checkpoint_volume_path.rstrip('/')}/bronze_checkpoint"

    @classmethod
    def from_args_and_env(cls, argv: Sequence[str] | None = None) -> LakehouseConfig:
        """Construye la configuración desde argumentos CLI con respaldo en variables de entorno."""
        default_catalog = os.getenv("DATABRICKS_CATALOG", "workspace")
        default_schema = os.getenv("DATABRICKS_SCHEMA", "aiops_orbital")
        default_volume = os.getenv(
            "DATABRICKS_VOLUME_PATH",
            f"/Volumes/{default_catalog}/{default_schema}/processed_telemetry",
        )
        default_checkpoint = os.getenv(
            "DATABRICKS_CHECKPOINT_VOLUME_PATH",
            f"/Volumes/{default_catalog}/{default_schema}/checkpoints",
        )
        default_experiment = os.getenv(
            "DATABRICKS_MLFLOW_EXPERIMENT",
            "/Shared/aiops_orbital_anomaly_detection",
        )

        parser = argparse.ArgumentParser(
            description="Parámetros de ejecución del pipeline Medallion AIOps Orbital."
        )
        parser.add_argument("--catalog", default=default_catalog)
        parser.add_argument("--schema", default=default_schema)
        parser.add_argument("--volume-path", default=default_volume)
        parser.add_argument("--checkpoint-volume-path", default=default_checkpoint)
        parser.add_argument("--mlflow-experiment", default=default_experiment)
        parser.add_argument("--window-seconds", type=float, default=5.0)

        parsed, _unknown = parser.parse_known_args(list(argv) if argv is not None else None)
        if parsed.window_seconds <= 0.0:
            raise ValueError("El tamaño de ventana temporal debe ser estrictamente positivo.")

        return cls(
            catalog=_validate_uc_identifier(parsed.catalog, "catalog"),
            schema=_validate_uc_identifier(parsed.schema, "schema"),
            volume_path=parsed.volume_path.strip().rstrip("/"),
            checkpoint_volume_path=parsed.checkpoint_volume_path.strip().rstrip("/"),
            mlflow_experiment_name=parsed.mlflow_experiment.strip(),
            window_seconds=float(parsed.window_seconds),
        )
