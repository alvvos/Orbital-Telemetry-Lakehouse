"""Contratos Pydantic de telemetría procesada y esquema explícito PyArrow para Parquet."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Tuple

import pyarrow as pa
from pydantic import BaseModel, Field


class AttitudeState(BaseModel):
    """Orientación espacial de la cabina (Navball)."""

    pitch: float = Field(..., description="Cabeceo en grados [-90, 90]")
    heading: float = Field(..., ge=0.0, le=360.0, description="Rumbo en grados [0, 360]")
    roll: float = Field(..., description="Alabeo en grados [-180, 180]")
    angle_of_attack: float = Field(0.0, description="Ángulo de ataque aerodinámico (AoA) en grados")


class KinematicsState(BaseModel):
    """Posicionamiento planetario y vectores de estado en 3D."""

    latitude: float = Field(..., ge=-90.0, le=90.0, description="Latitud planetaria")
    longitude: float = Field(..., ge=-180.0, le=180.0, description="Longitud planetaria")
    altitude_asl: float = Field(..., description="Altitud sobre el nivel del mar (m)")
    altitude_agl: float = Field(..., ge=0.0, description="Altitud real sobre el terreno (m)")
    position_eci: Tuple[float, float, float] = Field(
        ..., description="Vector posición (x, y, z) en marco inercial (m)"
    )
    velocity_eci: Tuple[float, float, float] = Field(
        ..., description="Vector velocidad (vx, vy, vz) en marco inercial (m/s)"
    )
    surface_speed: float = Field(..., ge=0.0, description="Velocidad respecto a la superficie (m/s)")
    orbital_speed: float = Field(..., ge=0.0, description="Velocidad en marco inercial (m/s)")


class OrbitalElements(BaseModel):
    """Elementos keplerianos para trazado de curvas orbitales 3D."""

    body_name: str = Field(..., description="Cuerpo celeste de referencia")
    apoapsis: float = Field(..., description="Altitud del apoastro (m)")
    periapsis: float = Field(..., description="Altitud del periastro (m)")
    eccentricity: float = Field(..., ge=0.0, description="Excentricidad orbital (e)")
    inclination: float = Field(..., description="Inclinación orbital en radianes (i)")
    semi_major_axis: float = Field(..., description="Semieje mayor en metros (a)")
    true_anomaly: float = Field(..., description="Anomalía verdadera en radianes")
    time_to_apoapsis: float = Field(..., description="Segundos hasta alcanzar el apoastro")


class EngineeringState(BaseModel):
    """Estado termodinámico, propulsivo y estructural del vehículo."""

    stage: int = Field(..., ge=0, description="Etapa actual del cohete")
    total_mass: float = Field(..., gt=0.0, description="Masa total actual (kg)")
    dry_mass: float = Field(..., gt=0.0, description="Masa estructural en seco (kg)")
    thrust: float = Field(..., ge=0.0, description="Empuje instantáneo de los motores (N)")
    available_thrust: float = Field(..., ge=0.0, description="Empuje máximo disponible (N)")
    specific_impulse: float = Field(..., ge=0.0, description="Impulso específico actual Isp (s)")
    throttle: float = Field(..., ge=0.0, le=1.0, description="Palanca de gases [0.0 - 1.0]")
    g_force: float = Field(..., description="Aceleración experimentada (G)")
    dynamic_pressure: float = Field(..., ge=0.0, description="Presión dinámica Q (Pa)")
    mach: float = Field(..., ge=0.0, description="Número de Mach")
    cockpit_temp: float = Field(..., gt=0.0, description="Temperatura de la cabina (K)")
    cockpit_max_temp: float = Field(..., gt=0.0, description="Temperatura crítica de cabina (K)")
    liquid_fuel_pct: float = Field(..., ge=0.0, le=100.0, description="Combustible líquido (%)")
    electric_charge_pct: float = Field(..., ge=0.0, le=100.0, description="Carga eléctrica (%)")


class RawTelemetryEvent(BaseModel):
    """Contrato raíz consumido desde telemetria.raw."""

    mission_id: str = Field(..., min_length=1)
    timestamp: float
    mission_time: float = Field(..., ge=0.0)
    vessel_status: str
    attitude: AttitudeState
    kinematics: KinematicsState
    orbital: OrbitalElements
    engineering: EngineeringState


class DerivedAnalytics(BaseModel):
    """Métricas aeroespaciales y derivadas calculadas por el motor ETL."""

    vertical_speed: float = Field(..., description="Derivada temporal de la altitud ASL (m/s)")
    vertical_acceleration: float = Field(
        ..., description="Segunda derivada temporal de la altitud (m/s^2)"
    )
    mass_flow_rate: float = Field(..., ge=0.0, description="Caudal másico consumido (kg/s)")
    stage_delta_v: float = Field(..., ge=0.0, description="Capacidad delta-v restante (m/s)")
    twr: float = Field(..., ge=0.0, description="Relación empuje-peso local")
    specific_orbital_energy: float = Field(..., description="Energía orbital específica (J/kg)")
    thermal_stress_index: float = Field(..., ge=0.0, description="Ratio térmico estructural")


class ProcessedTelemetryEvent(RawTelemetryEvent):
    """Contrato enriquecido publicado en telemetria.procesada."""

    analytics: DerivedAnalytics


TELEMETRY_ARROW_SCHEMA: pa.Schema = pa.schema(
    [
        pa.field("mission_id", pa.string(), nullable=False),
        pa.field("event_timestamp", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("event_timestamp_epoch", pa.float64(), nullable=False),
        pa.field("mission_time", pa.float64(), nullable=False),
        pa.field("vessel_status", pa.string(), nullable=False),
        pa.field("pitch", pa.float64(), nullable=False),
        pa.field("heading", pa.float64(), nullable=False),
        pa.field("roll", pa.float64(), nullable=False),
        pa.field("angle_of_attack", pa.float64(), nullable=False),
        pa.field("latitude", pa.float64(), nullable=False),
        pa.field("longitude", pa.float64(), nullable=False),
        pa.field("altitude_asl", pa.float64(), nullable=False),
        pa.field("altitude_agl", pa.float64(), nullable=False),
        pa.field("position_eci_x", pa.float64(), nullable=False),
        pa.field("position_eci_y", pa.float64(), nullable=False),
        pa.field("position_eci_z", pa.float64(), nullable=False),
        pa.field("velocity_eci_x", pa.float64(), nullable=False),
        pa.field("velocity_eci_y", pa.float64(), nullable=False),
        pa.field("velocity_eci_z", pa.float64(), nullable=False),
        pa.field("surface_speed", pa.float64(), nullable=False),
        pa.field("orbital_speed", pa.float64(), nullable=False),
        pa.field("body_name", pa.string(), nullable=False),
        pa.field("apoapsis", pa.float64(), nullable=False),
        pa.field("periapsis", pa.float64(), nullable=False),
        pa.field("eccentricity", pa.float64(), nullable=False),
        pa.field("inclination", pa.float64(), nullable=False),
        pa.field("semi_major_axis", pa.float64(), nullable=False),
        pa.field("true_anomaly", pa.float64(), nullable=False),
        pa.field("time_to_apoapsis", pa.float64(), nullable=False),
        pa.field("stage", pa.int32(), nullable=False),
        pa.field("total_mass", pa.float64(), nullable=False),
        pa.field("dry_mass", pa.float64(), nullable=False),
        pa.field("thrust", pa.float64(), nullable=False),
        pa.field("available_thrust", pa.float64(), nullable=False),
        pa.field("specific_impulse", pa.float64(), nullable=False),
        pa.field("throttle", pa.float64(), nullable=False),
        pa.field("g_force", pa.float64(), nullable=False),
        pa.field("dynamic_pressure", pa.float64(), nullable=False),
        pa.field("mach", pa.float64(), nullable=False),
        pa.field("cockpit_temp", pa.float64(), nullable=False),
        pa.field("cockpit_max_temp", pa.float64(), nullable=False),
        pa.field("liquid_fuel_pct", pa.float64(), nullable=False),
        pa.field("electric_charge_pct", pa.float64(), nullable=False),
        pa.field("vertical_speed", pa.float64(), nullable=False),
        pa.field("vertical_acceleration", pa.float64(), nullable=False),
        pa.field("mass_flow_rate", pa.float64(), nullable=False),
        pa.field("stage_delta_v", pa.float64(), nullable=False),
        pa.field("twr", pa.float64(), nullable=False),
        pa.field("specific_orbital_energy", pa.float64(), nullable=False),
        pa.field("thermal_stress_index", pa.float64(), nullable=False),
    ]
)


def flatten_telemetry_event(event: ProcessedTelemetryEvent) -> dict[str, Any]:
    """Aplana un ProcessedTelemetryEvent preservando sus 50 columnas escalares con marca UTC."""
    event_ts = datetime.fromtimestamp(event.timestamp, tz=timezone.utc)
    pos_x, pos_y, pos_z = event.kinematics.position_eci
    vel_x, vel_y, vel_z = event.kinematics.velocity_eci

    return {
        "mission_id": event.mission_id,
        "event_timestamp": event_ts,
        "event_timestamp_epoch": float(event.timestamp),
        "mission_time": float(event.mission_time),
        "vessel_status": event.vessel_status,
        "pitch": float(event.attitude.pitch),
        "heading": float(event.attitude.heading),
        "roll": float(event.attitude.roll),
        "angle_of_attack": float(event.attitude.angle_of_attack),
        "latitude": float(event.kinematics.latitude),
        "longitude": float(event.kinematics.longitude),
        "altitude_asl": float(event.kinematics.altitude_asl),
        "altitude_agl": float(event.kinematics.altitude_agl),
        "position_eci_x": float(pos_x),
        "position_eci_y": float(pos_y),
        "position_eci_z": float(pos_z),
        "velocity_eci_x": float(vel_x),
        "velocity_eci_y": float(vel_y),
        "velocity_eci_z": float(vel_z),
        "surface_speed": float(event.kinematics.surface_speed),
        "orbital_speed": float(event.kinematics.orbital_speed),
        "body_name": event.orbital.body_name,
        "apoapsis": float(event.orbital.apoapsis),
        "periapsis": float(event.orbital.periapsis),
        "eccentricity": float(event.orbital.eccentricity),
        "inclination": float(event.orbital.inclination),
        "semi_major_axis": float(event.orbital.semi_major_axis),
        "true_anomaly": float(event.orbital.true_anomaly),
        "time_to_apoapsis": float(event.orbital.time_to_apoapsis),
        "stage": int(event.engineering.stage),
        "total_mass": float(event.engineering.total_mass),
        "dry_mass": float(event.engineering.dry_mass),
        "thrust": float(event.engineering.thrust),
        "available_thrust": float(event.engineering.available_thrust),
        "specific_impulse": float(event.engineering.specific_impulse),
        "throttle": float(event.engineering.throttle),
        "g_force": float(event.engineering.g_force),
        "dynamic_pressure": float(event.engineering.dynamic_pressure),
        "mach": float(event.engineering.mach),
        "cockpit_temp": float(event.engineering.cockpit_temp),
        "cockpit_max_temp": float(event.engineering.cockpit_max_temp),
        "liquid_fuel_pct": float(event.engineering.liquid_fuel_pct),
        "electric_charge_pct": float(event.engineering.electric_charge_pct),
        "vertical_speed": float(event.analytics.vertical_speed),
        "vertical_acceleration": float(event.analytics.vertical_acceleration),
        "mass_flow_rate": float(event.analytics.mass_flow_rate),
        "stage_delta_v": float(event.analytics.stage_delta_v),
        "twr": float(event.analytics.twr),
        "specific_orbital_energy": float(event.analytics.specific_orbital_energy),
        "thermal_stress_index": float(event.analytics.thermal_stress_index),
    }
