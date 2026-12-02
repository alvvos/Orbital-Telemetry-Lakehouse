"""Validadores de consultas y parámetros para el Model Registry y MLflow."""

from __future__ import annotations

import re

from pydantic import BaseModel, Field, ValidationError

VERSION_PATTERN: re.Pattern[str] = re.compile(r"^[0-9]{1,8}$")
MISSION_FILTER_PATTERN: re.Pattern[str] = re.compile(r"^[A-Za-z0-9._-]{0,100}$")


class ModelFilterParams(BaseModel):
    """Parámetros validados para inspeccionar predicciones y umbrales del modelo."""

    threshold: float = Field(default=0.0, ge=-1.0, le=1.0)
    mission_id: str = Field(default="", max_length=100)


class ModelRegistryValidator:
    """Validador de dominio para el controlador del Model Registry."""

    @staticmethod
    def validate_version(version: str) -> str:
        """Valida que la versión de modelo registrada sea un entero positivo en texto."""
        cleaned = version.strip()
        if not VERSION_PATTERN.match(cleaned):
            raise ValueError(f"Versión de modelo inválida: '{version}'.")
        return cleaned

    @staticmethod
    def validate_filter_params(
        threshold: float | str = 0.0,
        mission_id: str = "",
    ) -> ModelFilterParams:
        """Valida umbral de score de anomalía y filtro opcional por misión."""
        cleaned_mission = mission_id.strip()
        if not MISSION_FILTER_PATTERN.match(cleaned_mission):
            raise ValueError(f"Filtro de misión inválido: '{mission_id}'.")
        try:
            return ModelFilterParams(
                threshold=float(threshold),
                mission_id=cleaned_mission,
            )
        except (ValueError, ValidationError) as exc:
            raise ValueError(f"Parámetros de evaluación de modelo inválidos: {exc}") from exc
