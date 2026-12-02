"""Contratos Pydantic fieles a RawTelemetryEvent y ProcessedTelemetryEvent (etl/models.py)."""

from __future__ import annotations

import math
from typing import Annotated, Tuple

from pydantic import AfterValidator, BaseModel, Field


def _require_finite(value: float) -> float:
    """Rechaza valores NaN o infinitos para preservar la integridad física y visual 3D."""
    if not math.isfinite(value):
        raise ValueError("El valor numérico debe ser finito.")
    return value


FiniteFloat = Annotated[float, AfterValidator(_require_finite)]


class AttitudeState(BaseModel):
    """Orientación espacial de la cabina (Navball)."""

    pitch: FiniteFloat = Field(..., description="Cabeceo en grados [-90, 90]")
    heading: FiniteFloat = Field(..., ge=0.0, le=360.0, description="Rumbo en grados [0, 360]")
    roll: FiniteFloat = Field(..., description="Alabeo en grados [-180, 180]")
    angle_of_attack: FiniteFloat = Field(
        0.0, description="Ángulo de ataque aerodinámico (AoA) en grados"
    )


class KinematicsState(BaseModel):
    """Posicionamiento planetario y vectores de estado en marco inercial ECI 3D."""

    latitude: FiniteFloat = Field(..., ge=-90.0, le=90.0)
    longitude: FiniteFloat = Field(..., ge=-180.0, le=180.0)
    altitude_asl: FiniteFloat
    altitude_agl: FiniteFloat = Field(..., ge=0.0)
    position_eci: Tuple[FiniteFloat, FiniteFloat, FiniteFloat]
    velocity_eci: Tuple[FiniteFloat, FiniteFloat, FiniteFloat]
    surface_speed: FiniteFloat = Field(..., ge=0.0)
    orbital_speed: FiniteFloat = Field(..., ge=0.0)


class OrbitalElements(BaseModel):
    """Elementos keplerianos para trazado de órbitas 3D."""

    body_name: str = Field(..., min_length=1)
    apoapsis: FiniteFloat
    periapsis: FiniteFloat
    eccentricity: FiniteFloat = Field(..., ge=0.0)
    inclination: FiniteFloat
    semi_major_axis: FiniteFloat
    true_anomaly: FiniteFloat
    time_to_apoapsis: FiniteFloat


class EngineeringState(BaseModel):
    """Estado termodinámico, propulsivo y estructural del vehículo."""

    stage: int = Field(..., ge=0)
    total_mass: FiniteFloat = Field(..., gt=0.0)
    dry_mass: FiniteFloat = Field(..., gt=0.0)
    thrust: FiniteFloat = Field(..., ge=0.0)
    available_thrust: FiniteFloat = Field(..., ge=0.0)
    specific_impulse: FiniteFloat = Field(..., ge=0.0)
    throttle: FiniteFloat = Field(..., ge=0.0, le=1.0)
    g_force: FiniteFloat
    dynamic_pressure: FiniteFloat = Field(..., ge=0.0)
    mach: FiniteFloat = Field(..., ge=0.0)
    cockpit_temp: FiniteFloat = Field(..., gt=0.0)
    cockpit_max_temp: FiniteFloat = Field(..., gt=0.0)
    liquid_fuel_pct: FiniteFloat = Field(..., ge=0.0, le=100.0)
    electric_charge_pct: FiniteFloat = Field(..., ge=0.0, le=100.0)


class RawTelemetryEvent(BaseModel):
    """Contrato raíz publicado en telemetria.raw."""

    mission_id: str = Field(..., min_length=1)
    timestamp: FiniteFloat
    mission_time: FiniteFloat = Field(..., ge=0.0)
    vessel_status: str = Field(..., min_length=1)
    attitude: AttitudeState
    kinematics: KinematicsState
    orbital: OrbitalElements
    engineering: EngineeringState


class DerivedAnalytics(BaseModel):
    """Métricas aeroespaciales derivadas calculadas en tiempo real por el motor ETL."""

    vertical_speed: FiniteFloat
    vertical_acceleration: FiniteFloat
    mass_flow_rate: FiniteFloat = Field(..., ge=0.0)
    stage_delta_v: FiniteFloat = Field(..., ge=0.0)
    twr: FiniteFloat = Field(..., ge=0.0)
    specific_orbital_energy: FiniteFloat
    thermal_stress_index: FiniteFloat = Field(..., ge=0.0)


class ProcessedTelemetryEvent(RawTelemetryEvent):
    """Contrato enriquecido consumido desde telemetria.procesada."""

    analytics: DerivedAnalytics
