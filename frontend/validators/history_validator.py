"""Validadores para búsqueda, edición, exportación y borrado del histórico de vuelos."""

from __future__ import annotations

import re
from typing import Literal

from pydantic import BaseModel, Field, ValidationError, field_validator

MISSION_ID_PATTERN: re.Pattern[str] = re.compile(r"^[A-Za-z0-9._-]{3,100}$")
SAFE_TAG_PATTERN: re.Pattern[str] = re.compile(r"^[A-Za-z0-9ÁÉÍÓÚáéíóúÑñ _.\-,]{0,120}$")


class HistoryFilterParams(BaseModel):
    """Filtros validados para el listado administrativo del histórico de vuelos."""

    search: str = Field(default="", max_length=80)
    status: Literal["ALL", "RUNNING", "STOPPED", "COMPLETED", "ARCHIVED"] = "ALL"
    origin: Literal["ALL", "LOCAL", "DATABRICKS"] = "ALL"
    limit: int = Field(default=50, ge=1, le=200)

    @field_validator("search")
    @classmethod
    def clean_search(cls, value: str) -> str:
        """Limpia espacios externos del término de búsqueda."""
        return value.strip()


class UpdateFlightMetadataCommand(BaseModel):
    """Datos validados para actualizar metadatos de un vuelo histórico."""

    name: str = Field(..., min_length=3, max_length=80)
    status: Literal["STOPPED", "COMPLETED", "ARCHIVED"] = "COMPLETED"
    tags: str = Field(default="", max_length=120)
    notes: str = Field(default="", max_length=500)

    @field_validator("name")
    @classmethod
    def clean_name(cls, value: str) -> str:
        """Normaliza y verifica longitud del nombre del vuelo."""
        cleaned = " ".join(value.strip().split())
        if len(cleaned) < 3:
            raise ValueError("El nombre del vuelo debe tener al menos 3 caracteres.")
        return cleaned

    @field_validator("tags")
    @classmethod
    def validate_tags(cls, value: str) -> str:
        """Valida y normaliza etiquetas separadas por comas."""
        cleaned = value.strip()
        if not SAFE_TAG_PATTERN.match(cleaned):
            raise ValueError("Las etiquetas solo admiten letras, números, guiones y comas.")
        normalized = [tag.strip() for tag in cleaned.split(",") if tag.strip()]
        return ", ".join(normalized)

    @field_validator("notes")
    @classmethod
    def clean_notes(cls, value: str) -> str:
        """Recorta espacios sobrantes en las observaciones del vuelo."""
        return value.strip()


class HistoryAdminValidator:
    """Validador de dominio para rutas de administración del histórico de vuelos."""

    @staticmethod
    def validate_mission_id(mission_id: str) -> str:
        """Comprueba que mission_id sea seguro y no contenga secuencias peligrosas."""
        cleaned = mission_id.strip()
        if not MISSION_ID_PATTERN.match(cleaned) or ".." in cleaned:
            raise ValueError(f"Identificador de misión inválido: '{mission_id}'.")
        return cleaned

    @staticmethod
    def validate_filters(
        search: str = "",
        status: str = "ALL",
        origin: str = "ALL",
        limit: int | str = 50,
    ) -> HistoryFilterParams:
        """Valida parámetros de filtrado del listado histórico."""
        try:
            return HistoryFilterParams(
                search=search,
                status=status.upper(),
                origin=origin.upper(),
                limit=int(limit),
            )
        except (ValueError, ValidationError) as exc:
            raise ValueError(f"Filtros de histórico inválidos: {exc}") from exc

    @staticmethod
    def validate_update(
        name: str,
        status: str,
        tags: str = "",
        notes: str = "",
    ) -> UpdateFlightMetadataCommand:
        """Valida el formulario de edición administrativa de un vuelo."""
        try:
            return UpdateFlightMetadataCommand(
                name=name,
                status=status.upper(),
                tags=tags,
                notes=notes,
            )
        except (ValueError, ValidationError) as exc:
            raise ValueError(f"Datos de actualización de vuelo inválidos: {exc}") from exc

    @staticmethod
    def validate_export_format(fmt: str) -> Literal["json", "csv"]:
        """Valida el formato solicitado para exportar un vuelo histórico."""
        normalized = fmt.strip().lower()
        if normalized not in {"json", "csv"}:
            raise ValueError("El formato de exportación debe ser 'json' o 'csv'.")
        return normalized
