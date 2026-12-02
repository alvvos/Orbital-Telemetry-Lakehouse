"""Validadores de comandos para iniciar y detener vuelos desde el panel de control."""

from __future__ import annotations

import re
from typing import Literal

from pydantic import BaseModel, Field, ValidationError, field_validator

from frontend.domain.models import FlightSourceMode

SAFE_NAME_PATTERN: re.Pattern[str] = re.compile(r"^[A-Za-z0-9ÁÉÍÓÚáéíóúÑñ _.\-/()]{3,80}$")


class StartFlightCommand(BaseModel):
    """Parámetros validados para iniciar una nueva sesión de vuelo."""

    name: str = Field(..., min_length=3, max_length=80)
    source_mode: FlightSourceMode = "SIMULATED_ASCENT"
    frequency_hz: float = Field(default=10.0, ge=1.0, le=20.0)
    inclination_deg: float = Field(default=28.5, ge=0.0, le=90.0)
    target_altitude_km: float = Field(default=100.0, ge=75.0, le=500.0)
    notes: str = Field(default="", max_length=500)

    @field_validator("name")
    @classmethod
    def validate_name(cls, value: str) -> str:
        """Verifica que el nombre del vuelo sea legible y carezca de caracteres inseguros."""
        cleaned = " ".join(value.strip().split())
        if not SAFE_NAME_PATTERN.match(cleaned):
            raise ValueError(
                "El nombre del vuelo debe tener entre 3 y 80 caracteres alfanuméricos válidos."
            )
        return cleaned

    @field_validator("notes")
    @classmethod
    def clean_notes(cls, value: str) -> str:
        """Normaliza espacios en blanco en las notas operativas."""
        return value.strip()


class StopFlightCommand(BaseModel):
    """Parámetros validados para detener un vuelo en curso."""

    final_status: Literal["STOPPED", "COMPLETED"] = "STOPPED"
    notes: str = Field(default="", max_length=500)

    @field_validator("notes")
    @classmethod
    def clean_notes(cls, value: str) -> str:
        """Normaliza las notas de cierre del vuelo."""
        return value.strip()


class FlightControlValidator:
    """Validador de dominio para formularios de control de vuelos."""

    @staticmethod
    def validate_start(
        name: str,
        source_mode: str,
        frequency_hz: str | float = 10.0,
        inclination_deg: str | float = 28.5,
        target_altitude_km: str | float = 100.0,
        notes: str = "",
    ) -> StartFlightCommand:
        """Valida los parámetros de arranque de vuelo y normaliza errores."""
        try:
            return StartFlightCommand(
                name=name,
                source_mode=source_mode,
                frequency_hz=float(frequency_hz),
                inclination_deg=float(inclination_deg),
                target_altitude_km=float(target_altitude_km),
                notes=notes,
            )
        except (ValueError, ValidationError) as exc:
            raise ValueError(f"Parámetros de inicio de vuelo inválidos: {exc}") from exc

    @staticmethod
    def validate_stop(
        final_status: str = "STOPPED",
        notes: str = "",
    ) -> StopFlightCommand:
        """Valida los parámetros de detención del vuelo activo."""
        try:
            return StopFlightCommand(final_status=final_status, notes=notes)
        except (ValueError, ValidationError) as exc:
            raise ValueError(f"Parámetros de parada de vuelo inválidos: {exc}") from exc
