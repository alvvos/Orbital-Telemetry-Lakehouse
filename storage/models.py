from datetime import datetime
from sqlmodel import Field, SQLModel

class TelemetryRecord(SQLModel, table=True):
    __tablename__ = "telemetry_history"
    
    time: datetime = Field(primary_key=True, description="Timestamp UTC del evento")
    mission_time: float = Field(index=True)
    vessel_status: str
    
    latitude: float
    longitude: float
    altitude_asl: float
    altitude_agl: float
    surface_speed: float
    orbital_speed: float
    
    stage: int
    total_mass: float
    thrust: float
    throttle: float
    g_force: float
    dynamic_pressure: float
    
    vertical_speed: float
    vertical_acceleration: float
    mass_flow_rate: float
    stage_delta_v: float
    twr: float
    specific_orbital_energy: float
    thermal_stress_index: float