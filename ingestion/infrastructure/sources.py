import time
import math
import random
import uuid
from datetime import datetime, timezone
from typing import Optional, Protocol
import krpc
from domain.models import (
    RawTelemetryEvent,
    AttitudeState,
    KinematicsState,
    OrbitalElements,
    EngineeringState
)


def generate_mission_id(timestamp: Optional[float] = None) -> str:
    """Genera un identificador canónico único de misión en el punto de origen."""
    ts = time.time() if timestamp is None else timestamp
    ts_str = datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"mission_{ts_str}_{uuid.uuid4().hex[:8]}"


class TelemetrySource(Protocol):
    """Contrato de interfaz para cualquier proveedor de telemetría espacial."""
    mission_id: str
    def read_telemetry(self) -> RawTelemetryEvent:
        ...
    def close(self) -> None:
        ...

class KRPCSource:
    """Conector en tiempo real hacia Kerbal Space Program vía protocolo RPC."""
    def __init__(self, name: str = "IngestionService", mission_id: Optional[str] = None):
        self.mission_id = mission_id or generate_mission_id()
        self.conn = krpc.connect(name=name)
        self.vessel = self.conn.space_center.active_vessel
        self.body = self.vessel.orbit.body
        self.surf_frame = self.body.reference_frame
        self.eci_frame = self.body.non_rotating_reference_frame
        self.flight_surf = self.vessel.flight(self.surf_frame)
        self.flight_eci = self.vessel.flight(self.eci_frame)

    def read_telemetry(self) -> RawTelemetryEvent:
        orbit = self.vessel.orbit
        control = self.vessel.control
        root_part = self.vessel.parts.root
        resources = self.vessel.resources

        lf_max = resources.max("LiquidFuel")
        lf_pct = (resources.amount("LiquidFuel") / lf_max * 100.0) if lf_max > 0 else 0.0
        ec_max = resources.max("ElectricCharge")
        ec_pct = (resources.amount("ElectricCharge") / ec_max * 100.0) if ec_max > 0 else 100.0

        return RawTelemetryEvent(
            mission_id=self.mission_id,
            timestamp=time.time(),
            mission_time=self.vessel.met,
            vessel_status=self.vessel.situation.name,
            attitude=AttitudeState(
                pitch=self.flight_surf.pitch,
                heading=self.flight_surf.heading,
                roll=self.flight_surf.roll,
                angle_of_attack=self.flight_surf.angle_of_attack
            ),
            kinematics=KinematicsState(
                latitude=self.flight_surf.latitude,
                longitude=self.flight_surf.longitude,
                altitude_asl=self.flight_surf.mean_altitude,
                altitude_agl=max(0.0, self.flight_surf.surface_altitude),
                position_eci=self.vessel.position(self.eci_frame),
                velocity_eci=self.vessel.velocity(self.eci_frame),
                surface_speed=self.flight_surf.speed,
                orbital_speed=self.flight_eci.speed
            ),
            orbital=OrbitalElements(
                body_name=self.body.name,
                apoapsis=orbit.apoapsis_altitude,
                periapsis=orbit.periapsis_altitude,
                eccentricity=orbit.eccentricity,
                inclination=orbit.inclination,
                semi_major_axis=orbit.semi_major_axis,
                true_anomaly=orbit.true_anomaly,
                time_to_apoapsis=orbit.time_to_apoapsis
            ),
            engineering=EngineeringState(
                stage=control.current_stage,
                total_mass=self.vessel.mass,
                dry_mass=self.vessel.dry_mass,
                thrust=self.vessel.thrust,
                available_thrust=self.vessel.available_thrust,
                specific_impulse=self.vessel.specific_impulse,
                throttle=control.throttle,
                g_force=self.flight_surf.g_force,
                dynamic_pressure=self.flight_surf.dynamic_pressure,
                mach=self.flight_surf.mach,
                cockpit_temp=root_part.skin_temperature,
                cockpit_max_temp=root_part.max_skin_temperature,
                liquid_fuel_pct=lf_pct,
                electric_charge_pct=ec_pct
            )
        )

    def close(self) -> None:
        self.conn.close()

class MockSource:
    """Simulador físico sintético de ascenso y propagación kepleriana sobre Kerbin."""
    def __init__(self, dt: float = 0.1, mission_id: Optional[str] = None):
        self.mission_id = mission_id or generate_mission_id()
        self.dt = dt
        self.met = 0.0
        self.r_planet = 600000.0
        self.mu = 3.5316e12
        self.omega_planet = 2.0 * math.pi / 21549.425
        self.inclination = math.radians(28.5)
        self.dry_mass = 18000.0
        self.fuel_mass = 72000.0
        self.initial_fuel = 72000.0
        self.lon_0 = -74.557

    def read_telemetry(self) -> RawTelemetryEvent:
        self.met += self.dt
        ascent_duration = 150.0

        if self.met < ascent_duration:
            progress = self.met / ascent_duration
            status = "FLYING" if progress < 0.7 else "SUB_ORBITAL"
            stage = 2 if progress < 0.5 else 1
            alt_asl = 100000.0 * (progress ** 1.6)
            pitch = max(0.0, 90.0 * (1.0 - progress ** 0.85))
            throttle = 1.0
            avail_thrust = 1500000.0 if stage == 2 else 650000.0
            thrust = avail_thrust * throttle
            isp = 290.0 + 55.0 * progress
            self.fuel_mass = max(5000.0, self.fuel_mass - (thrust / (isp * 9.80665)) * self.dt)
            orb_speed = 175.0 + 2071.0 * (progress ** 1.2)
            surf_speed = max(0.0, orb_speed - 175.0)
            apoapsis = min(105000.0, alt_asl + 45000.0 * math.sin(progress * math.pi * 0.5))
            periapsis = -500000.0 * (1.0 - progress) + 98500.0 * progress
            ecc = max(0.002, 0.75 * (1.0 - progress))
            q = 38000.0 * math.exp(-((self.met - 42.0) / 16.0) ** 2) if alt_asl < 70000.0 else 0.0
            cockpit_temp = 288.15 + 850.0 * math.exp(-((self.met - 55.0) / 22.0) ** 2)
        else:
            status = "ORBITING"
            stage = 1
            alt_asl = 100000.0 + 1500.0 * math.cos(0.003 * (self.met - ascent_duration))
            pitch = 0.0
            throttle = 0.0
            avail_thrust = 650000.0
            thrust = 0.0
            isp = 345.0
            r_current = self.r_planet + alt_asl
            orb_speed = math.sqrt(self.mu / r_current)
            surf_speed = orb_speed - 175.0 * math.cos(self.inclination)
            apoapsis = 101500.0
            periapsis = 98500.0
            ecc = (apoapsis - periapsis) / (2.0 * self.r_planet + apoapsis + periapsis)
            q = 0.0
            cockpit_temp = 295.0 + 15.0 * math.sin(0.003 * self.met)

        r = self.r_planet + alt_asl
        sma = self.r_planet + 0.5 * (apoapsis + periapsis)
        omega_orb = math.sqrt(self.mu / (max(self.r_planet, sma) ** 3))
        u = (omega_orb * self.met) % (2.0 * math.pi)

        x_orb = r * math.cos(u)
        y_orb = r * math.sin(u)
        x_eci = x_orb
        y_eci = y_orb * math.cos(self.inclination)
        z_eci = y_orb * math.sin(self.inclination)

        # Velocidad radial (ascenso) y tangencial (horizontal) en el plano orbital
        v_radial = (160000.0 / ascent_duration) * (progress ** 0.6) if self.met < ascent_duration else -4.5 * math.sin(0.003 * (self.met - ascent_duration))
        v_tangential = math.sqrt(max(0.0, orb_speed ** 2 - v_radial ** 2))

        vx_orb = v_radial * math.cos(u) - v_tangential * math.sin(u)
        vy_orb = v_radial * math.sin(u) + v_tangential * math.cos(u)
        vx_eci = vx_orb
        vy_eci = vy_orb * math.cos(self.inclination)
        vz_eci = vy_orb * math.sin(self.inclination)

        lat = math.degrees(math.asin(max(-1.0, min(1.0, z_eci / r))))
        lon_eci = math.degrees(math.atan2(y_eci, x_eci))
        lon = ((lon_eci - math.degrees(self.omega_planet * self.met) + self.lon_0 + 180.0) % 360.0) - 180.0

        total_mass = self.dry_mass + self.fuel_mass
        g_force = (thrust / total_mass) / 9.80665 if thrust > 0 else 0.02
        mach = surf_speed / 340.0 if alt_asl < 70000.0 else 0.0

        return RawTelemetryEvent(
            mission_id=self.mission_id,
            timestamp=time.time(),
            mission_time=round(self.met, 2),
            vessel_status=status,
            attitude=AttitudeState(
                pitch=round(pitch + random.uniform(-0.1, 0.1), 2),
                heading=round(90.0 - math.degrees(self.inclination) * math.cos(u), 2) % 360.0,
                roll=round(random.uniform(-0.2, 0.2), 2),
                angle_of_attack=round(random.uniform(0.0, 1.8) if q > 0 else 0.0, 2)
            ),
            kinematics=KinematicsState(
                latitude=round(lat, 5),
                longitude=round(lon, 5),
                altitude_asl=round(alt_asl, 2),
                altitude_agl=round(max(0.0, alt_asl - 65.0), 2),
                position_eci=(round(x_eci, 2), round(y_eci, 2), round(z_eci, 2)),
                velocity_eci=(round(vx_eci, 2), round(vy_eci, 2), round(vz_eci, 2)),
                surface_speed=round(surf_speed, 2),
                orbital_speed=round(orb_speed, 2)
            ),
            orbital=OrbitalElements(
                body_name="Kerbin",
                apoapsis=round(apoapsis, 2),
                periapsis=round(periapsis, 2),
                eccentricity=round(ecc, 5),
                inclination=round(self.inclination, 5),
                semi_major_axis=round(sma, 2),
                true_anomaly=round(u, 5),
                time_to_apoapsis=round((math.pi - (u % math.pi)) / omega_orb, 1)
            ),
            engineering=EngineeringState(
                stage=stage,
                total_mass=round(total_mass, 2),
                dry_mass=self.dry_mass,
                thrust=round(thrust, 2),
                available_thrust=avail_thrust,
                specific_impulse=round(isp, 2),
                throttle=throttle,
                g_force=round(g_force, 3),
                dynamic_pressure=round(q, 2),
                mach=round(mach, 2),
                cockpit_temp=round(cockpit_temp, 2),
                cockpit_max_temp=2400.0,
                liquid_fuel_pct=round((self.fuel_mass / self.initial_fuel) * 100.0, 2),
                electric_charge_pct=round(max(20.0, 100.0 - (self.met * 0.02) % 15.0), 2)
            )
        )

    def close(self) -> None:
        pass
