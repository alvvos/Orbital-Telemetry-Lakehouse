"""Validador estricto de telemetría procesada entrante desde Kafka."""

from __future__ import annotations

import json
from typing import Any

from pydantic import ValidationError

from frontend.domain.contracts import ProcessedTelemetryEvent
from frontend.domain.models import FlightTrajectoryPoint


class TelemetryValidationError(ValueError):
    """Error emitido cuando un mensaje del topic incumple ProcessedTelemetryEvent."""


class TelemetryValidator:
    """Valida mensajes de telemetria.procesada y los proyecta al formato 3D."""

    @staticmethod
    def parse_message(raw_payload: bytes | str | dict[str, Any]) -> ProcessedTelemetryEvent:
        """Valida un payload crudo frente al contrato ProcessedTelemetryEvent."""
        try:
            if isinstance(raw_payload, bytes):
                decoded = json.loads(raw_payload.decode("utf-8"))
            elif isinstance(raw_payload, str):
                decoded = json.loads(raw_payload)
            elif isinstance(raw_payload, dict):
                decoded = raw_payload
            else:
                raise TelemetryValidationError("Tipo de carga de telemetría no soportado.")
            return ProcessedTelemetryEvent.model_validate(decoded)
        except (UnicodeDecodeError, json.JSONDecodeError, ValidationError) as exc:
            raise TelemetryValidationError(f"Payload de telemetría inválido: {exc}") from exc

    @staticmethod
    def to_trajectory_point(
        event: ProcessedTelemetryEvent,
        anomaly_score: float | None = None,
        is_anomaly: bool = False,
    ) -> FlightTrajectoryPoint:
        """Transforma un evento validado en un punto aplanado para visualización 3D."""
        return FlightTrajectoryPoint(
            timestamp=event.timestamp,
            mission_time=event.mission_time,
            vessel_status=event.vessel_status,
            body_name=event.orbital.body_name,
            stage=event.engineering.stage,
            position_eci_x=event.kinematics.position_eci[0],
            position_eci_y=event.kinematics.position_eci[1],
            position_eci_z=event.kinematics.position_eci[2],
            velocity_eci_x=event.kinematics.velocity_eci[0],
            velocity_eci_y=event.kinematics.velocity_eci[1],
            velocity_eci_z=event.kinematics.velocity_eci[2],
            latitude=event.kinematics.latitude,
            longitude=event.kinematics.longitude,
            altitude_asl=event.kinematics.altitude_asl,
            orbital_speed=event.kinematics.orbital_speed,
            surface_speed=event.kinematics.surface_speed,
            vertical_speed=event.analytics.vertical_speed,
            vertical_acceleration=event.analytics.vertical_acceleration,
            pitch=event.attitude.pitch,
            heading=event.attitude.heading,
            roll=event.attitude.roll,
            angle_of_attack=event.attitude.angle_of_attack,
            apoapsis=event.orbital.apoapsis,
            periapsis=event.orbital.periapsis,
            eccentricity=event.orbital.eccentricity,
            inclination=event.orbital.inclination,
            semi_major_axis=event.orbital.semi_major_axis,
            true_anomaly=event.orbital.true_anomaly,
            g_force=event.engineering.g_force,
            dynamic_pressure=event.engineering.dynamic_pressure,
            mach=event.engineering.mach,
            thermal_stress_index=event.analytics.thermal_stress_index,
            cockpit_temp=event.engineering.cockpit_temp,
            cockpit_max_temp=event.engineering.cockpit_max_temp,
            liquid_fuel_pct=event.engineering.liquid_fuel_pct,
            electric_charge_pct=event.engineering.electric_charge_pct,
            twr=event.analytics.twr,
            stage_delta_v=event.analytics.stage_delta_v,
            specific_orbital_energy=event.analytics.specific_orbital_energy,
            anomaly_score=anomaly_score,
            is_anomaly=is_anomaly,
        )
