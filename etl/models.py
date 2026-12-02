from typing import Tuple
from pydantic import BaseModel, Field

class AttitudeState(BaseModel):
    """Orientación espacial de la cabina (Navball)."""
    pitch: float = Field(..., description="Cabeceo en grados [-90, 90]")
    heading: float = Field(..., ge=0.0, le=360.0, description="Rumbo en grados [0, 360]")
    roll: float = Field(..., description="Alabeo en grados [-180, 180]")
    angle_of_attack: float = Field(0.0, description="Ángulo de ataque aerodinámico (AoA) en grados")

class KinematicsState(BaseModel):
    """Posicionamiento planetario y vectores de estado en 3D."""
    latitude: float = Field(..., ge=-90.0, le=90.0, description="Latitud planetaria para Ground Track")
    longitude: float = Field(..., ge=-180.0, le=180.0, description="Longitud planetaria para Ground Track")
    altitude_asl: float = Field(..., description="Altitud sobre el nivel del mar (m)")
    altitude_agl: float = Field(..., ge=0.0, description="Altitud real sobre el terreno (m)")
    position_eci: Tuple[float, float, float] = Field(..., description="Vector posición (x, y, z) en marco inercial (m)")
    velocity_eci: Tuple[float, float, float] = Field(..., description="Vector velocidad (vx, vy, vz) en marco inercial (m/s)")
    surface_speed: float = Field(..., ge=0.0, description="Velocidad respecto a la superficie (m/s)")
    orbital_speed: float = Field(..., ge=0.0, description="Velocidad en marco inercial (m/s)")

class OrbitalElements(BaseModel):
    """Elementos keplerianos para trazado de curvas orbitales 3D."""
    body_name: str = Field(..., description="Cuerpo celeste de referencia (ej. Kerbin, Mun)")
    apoapsis: float = Field(..., description="Altitud del apoastro (m)")
    periapsis: float = Field(..., description="Altitud del periastro (m)")
    eccentricity: float = Field(..., ge=0.0, description="Excentricidad orbital (e)")
    inclination: float = Field(..., description="Inclinación orbital en radianes (i)")
    semi_major_axis: float = Field(..., description="Semieje mayor en metros (a)")
    true_anomaly: float = Field(..., description="Anomalía verdadera en radianes (posición en la elipse)")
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
    cockpit_temp: float = Field(..., gt=0.0, description="Temperatura de la piel de la cabina (K)")
    cockpit_max_temp: float = Field(..., gt=0.0, description="Temperatura crítica de destrucción de la cabina (K)")
    liquid_fuel_pct: float = Field(..., ge=0.0, le=100.0, description="Porcentaje de combustible líquido en la etapa")
    electric_charge_pct: float = Field(..., ge=0.0, le=100.0, description="Porcentaje de baterías de la nave")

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
    """Métricas aeroespaciales y derivadas calculadas en tiempo real por el motor ETL."""
    vertical_speed: float = Field(..., description="Derivada temporal de la altitud ASL (m/s)")
    vertical_acceleration: float = Field(..., description="Segunda derivada temporal de la altitud (m/s^2)")
    mass_flow_rate: float = Field(..., ge=0.0, description="Caudal másico de propelente consumido (kg/s)")
    stage_delta_v: float = Field(..., ge=0.0, description="Capacidad de maniobra restante según Tsiolkovsky (m/s)")
    twr: float = Field(..., ge=0.0, description="Relación Empuje-Peso respecto a la gravedad local")
    specific_orbital_energy: float = Field(..., description="Energía orbital específica vis-viva (J/kg)")
    thermal_stress_index: float = Field(..., ge=0.0, description="Ratio térmico respecto al límite estructural [0, 1+]")

class ProcessedTelemetryEvent(RawTelemetryEvent):
    """Contrato enriquecido publicado en telemetria.procesada."""
    analytics: DerivedAnalytics
