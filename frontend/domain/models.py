"""Entidades de dominio para control de vuelos, histórico administrable y Model Registry."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field

FlightStatus = Literal["RUNNING", "STOPPED", "COMPLETED", "ARCHIVED"]
FlightSourceMode = Literal[
    "SIMULATED_ASCENT",
    "SIMULATED_ANOMALY",
    "KAFKA_OBSERVE",
    "INGESTION_ENGINE",
]


class FlightSessionRecord(BaseModel):
    """Resumen administrativo y físico de un vuelo almacenado en el histórico."""

    mission_id: str
    name: str
    source_mode: FlightSourceMode = "KAFKA_OBSERVE"
    status: FlightStatus = "RUNNING"
    body_name: str = "Kerbin"
    notes: str = ""
    tags: str = ""
    started_at: float
    ended_at: float | None = None
    duration_met_s: float = 0.0
    sample_count: int = 0
    max_altitude_asl_m: float = 0.0
    max_orbital_speed_ms: float = 0.0
    max_dynamic_pressure_pa: float = 0.0
    max_thermal_stress_index: float = 0.0
    max_g_force: float = 0.0
    min_liquid_fuel_pct: float = 100.0
    final_specific_orbital_energy: float = 0.0
    reached_orbit: bool = False
    anomaly_count: int = 0
    min_anomaly_score: float | None = None
    origin: Literal["LOCAL", "DATABRICKS"] = "LOCAL"


class FlightTrajectoryPoint(BaseModel):
    """Muestra aplanada de telemetría procesada lista para gráficos 3D y replay."""

    timestamp: float
    mission_time: float
    vessel_status: str
    body_name: str
    stage: int
    position_eci_x: float
    position_eci_y: float
    position_eci_z: float
    velocity_eci_x: float
    velocity_eci_y: float
    velocity_eci_z: float
    latitude: float
    longitude: float
    altitude_asl: float
    orbital_speed: float
    surface_speed: float
    vertical_speed: float
    vertical_acceleration: float
    pitch: float
    heading: float
    roll: float
    angle_of_attack: float
    apoapsis: float
    periapsis: float
    eccentricity: float
    inclination: float
    semi_major_axis: float
    true_anomaly: float
    g_force: float
    dynamic_pressure: float
    mach: float
    thermal_stress_index: float
    cockpit_temp: float
    cockpit_max_temp: float
    liquid_fuel_pct: float
    electric_charge_pct: float
    twr: float
    stage_delta_v: float
    specific_orbital_energy: float
    anomaly_score: float | None = None
    is_anomaly: bool = False


class LiveAnomalyAssessment(BaseModel):
    """Evaluación en tiempo real del estado nominal o anómalo de la telemetría recibida."""

    score: float
    is_anomaly: bool
    threshold: float = 0.0
    severity: Literal["NOMINAL", "WARNING", "ANOMALY"] = "NOMINAL"
    model_source: str = "Reglas de envolvente física (offline)"
    reasons: list[str] = Field(default_factory=list)


class ModelVersionSummary(BaseModel):
    """Metadatos de una versión registrada en Unity Catalog Model Registry."""

    version: str
    status: str = "READY"
    run_id: str | None = None
    source: str | None = None
    creation_timestamp: int | None = None
    last_updated_timestamp: int | None = None
    aliases: list[str] = Field(default_factory=list)
    description: str = ""


class MlflowRunSummary(BaseModel):
    """Resumen de ejecución de entrenamiento registrado en MLflow."""

    run_id: str
    run_name: str = "isolation_forest_orbital_anomalies"
    status: str = "FINISHED"
    start_time: int | None = None
    end_time: int | None = None
    params: dict[str, Any] = Field(default_factory=dict)
    metrics: dict[str, float] = Field(default_factory=dict)


class DatabricksMissionPrediction(BaseModel):
    """Resultado de ventana evaluada en la tabla gold_anomaly_predictions."""

    mission_id: str
    window_index: int
    window_start_met: float
    window_end_met: float
    dominant_vessel_status: str
    anomaly_score: float
    is_anomaly: bool
    mlflow_run_id: str | None = None
    gold_delta_version: int | None = None


class ModelRegistrySnapshot(BaseModel):
    """Estado consolidado del Model Registry (Unity Catalog + MLflow) y resultados."""

    connected: bool
    mode_label: str
    registered_model_name: str
    experiment_name: str
    versions: list[ModelVersionSummary] = Field(default_factory=list)
    latest_run: MlflowRunSummary | None = None
    recent_runs: list[MlflowRunSummary] = Field(default_factory=list)
    recent_predictions: list[DatabricksMissionPrediction] = Field(default_factory=list)
    error_message: str | None = None
    fetched_at: float
