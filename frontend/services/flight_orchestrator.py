"""Orquestador desacoplado de arranque y parada de vuelos sobre telemetria.raw."""

from __future__ import annotations

import json
import logging
import math
import random
import threading
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Callable

import httpx

from frontend.config import FrontendConfig
from frontend.domain.contracts import (
    AttitudeState,
    EngineeringState,
    KinematicsState,
    OrbitalElements,
    RawTelemetryEvent,
)
from frontend.domain.exceptions import DomainValidationError
from frontend.domain.models import FlightSessionRecord
from frontend.services.history_repository import FlightHistoryRepository
from frontend.validators.flight_validator import StartFlightCommand, StopFlightCommand

logger = logging.getLogger(__name__)


def generate_mission_id(timestamp: float | None = None) -> str:
    """Genera un identificador canónico único de misión compatible con todo el pipeline."""
    ts = time.time() if timestamp is None else timestamp
    ts_str = datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"mission_{ts_str}_{uuid.uuid4().hex[:8]}"


class ControlledOrbitalSimulator:
    """Propagador físico de ascenso y órbita kepleriana 3D sobre Kerbin compatible con etl/."""

    def __init__(
        self,
        dt: float = 0.1,
        inclination_deg: float = 28.5,
        target_altitude_km: float = 100.0,
        inject_anomaly: bool = False,
        mission_id: str | None = None,
    ) -> None:
        """Configura parámetros orbitales y el modo opcional de inyección de anomalías."""
        self._mission_id = mission_id or generate_mission_id()
        self._dt = dt
        self._met = 0.0
        self._r_planet = 600000.0
        self._mu = 3.5316e12
        self._omega_planet = 2.0 * math.pi / 21549.425
        self._inclination = math.radians(inclination_deg)
        self._target_altitude_m = target_altitude_km * 1000.0
        self._inject_anomaly = inject_anomaly
        self._dry_mass = 18000.0
        self._fuel_mass = 72000.0
        self._initial_fuel = 72000.0
        self._lon_0 = -74.557

    def next_event(self) -> RawTelemetryEvent:
        """Avanza un paso temporal dt y genera un RawTelemetryEvent físicamente consistente."""
        self._met += self._dt
        ascent_duration = 150.0
        anomaly_window = self._inject_anomaly and (45.0 <= self._met <= 75.0)

        if self._met < ascent_duration:
            progress = self._met / ascent_duration
            status = "FLYING" if progress < 0.7 else "SUB_ORBITAL"
            stage = 2 if progress < 0.5 else 1
            alt_asl = self._target_altitude_m * (progress ** 1.6)
            pitch = max(0.0, 90.0 * (1.0 - progress ** 0.85))
            throttle = 1.0
            avail_thrust = 1500000.0 if stage == 2 else 650000.0
            thrust = avail_thrust * throttle
            isp = 290.0 + 55.0 * progress
            self._fuel_mass = max(
                5000.0, self._fuel_mass - (thrust / (isp * 9.80665)) * self._dt
            )
            orb_speed = 175.0 + 2071.0 * (progress ** 1.2)
            surf_speed = max(0.0, orb_speed - 175.0)
            apoapsis = min(
                self._target_altitude_m + 5000.0,
                alt_asl + 45000.0 * math.sin(progress * math.pi * 0.5),
            )
            periapsis = -500000.0 * (1.0 - progress) + (
                self._target_altitude_m - 1500.0
            ) * progress
            ecc = max(0.002, 0.75 * (1.0 - progress))
            q = (
                38000.0 * math.exp(-((self._met - 42.0) / 16.0) ** 2)
                if alt_asl < 70000.0
                else 0.0
            )
            cockpit_temp = 288.15 + 850.0 * math.exp(-((self._met - 55.0) / 22.0) ** 2)
        else:
            progress = 1.0
            status = "ORBITING"
            stage = 1
            alt_asl = self._target_altitude_m + 1500.0 * math.cos(
                0.003 * (self._met - ascent_duration)
            )
            pitch = 0.0
            throttle = 0.0
            avail_thrust = 650000.0
            thrust = 0.0
            isp = 345.0
            r_current = self._r_planet + alt_asl
            orb_speed = math.sqrt(self._mu / r_current)
            surf_speed = max(0.0, orb_speed - 175.0 * math.cos(self._inclination))
            apoapsis = self._target_altitude_m + 1500.0
            periapsis = self._target_altitude_m - 1500.0
            ecc = (apoapsis - periapsis) / (2.0 * self._r_planet + apoapsis + periapsis)
            q = 0.0
            cockpit_temp = 295.0 + 15.0 * math.sin(0.003 * self._met)

        if anomaly_window:
            q = max(q * 1.65, 56000.0)
            cockpit_temp = 1780.0 + 140.0 * math.sin(self._met)
            aoa = round(16.5 + random.uniform(-1.5, 2.5), 2)
        else:
            aoa = round(random.uniform(0.0, 1.8) if q > 0 else 0.0, 2)

        r = self._r_planet + alt_asl
        sma = self._r_planet + 0.5 * (apoapsis + periapsis)
        omega_orb = math.sqrt(self._mu / (max(self._r_planet, sma) ** 3))
        u = (omega_orb * self._met) % (2.0 * math.pi)

        x_orb = r * math.cos(u)
        y_orb = r * math.sin(u)
        x_eci = x_orb
        y_eci = y_orb * math.cos(self._inclination)
        z_eci = y_orb * math.sin(self._inclination)

        v_radial = (
            (160000.0 / ascent_duration) * (progress ** 0.6)
            if self._met < ascent_duration
            else -4.5 * math.sin(0.003 * (self._met - ascent_duration))
        )
        v_tangential = math.sqrt(max(0.0, orb_speed ** 2 - v_radial ** 2))

        vx_orb = v_radial * math.cos(u) - v_tangential * math.sin(u)
        vy_orb = v_radial * math.sin(u) + v_tangential * math.cos(u)
        vx_eci = vx_orb
        vy_eci = vy_orb * math.cos(self._inclination)
        vz_eci = vy_orb * math.sin(self._inclination)

        lat = math.degrees(math.asin(max(-1.0, min(1.0, z_eci / r))))
        lon_eci = math.degrees(math.atan2(y_eci, x_eci))
        lon = (
            (lon_eci - math.degrees(self._omega_planet * self._met) + self._lon_0 + 180.0)
            % 360.0
        ) - 180.0

        total_mass = self._dry_mass + self._fuel_mass
        g_force = (thrust / total_mass) / 9.80665 if thrust > 0 else 0.02
        if anomaly_window:
            g_force = max(g_force * 2.4, 6.8)
        mach = surf_speed / 340.0 if alt_asl < 70000.0 else 0.0

        return RawTelemetryEvent(
            mission_id=self._mission_id,
            timestamp=time.time(),
            mission_time=round(self._met, 2),
            vessel_status=status,
            attitude=AttitudeState(
                pitch=round(pitch + random.uniform(-0.1, 0.1), 2),
                heading=round(90.0 - math.degrees(self._inclination) * math.cos(u), 2)
                % 360.0,
                roll=round(random.uniform(-0.2, 0.2), 2),
                angle_of_attack=aoa,
            ),
            kinematics=KinematicsState(
                latitude=round(lat, 5),
                longitude=round(lon, 5),
                altitude_asl=round(alt_asl, 2),
                altitude_agl=round(max(0.0, alt_asl - 65.0), 2),
                position_eci=(round(x_eci, 2), round(y_eci, 2), round(z_eci, 2)),
                velocity_eci=(round(vx_eci, 2), round(vy_eci, 2), round(vz_eci, 2)),
                surface_speed=round(surf_speed, 2),
                orbital_speed=round(orb_speed, 2),
            ),
            orbital=OrbitalElements(
                body_name="Kerbin",
                apoapsis=round(apoapsis, 2),
                periapsis=round(periapsis, 2),
                eccentricity=round(ecc, 5),
                inclination=round(self._inclination, 5),
                semi_major_axis=round(sma, 2),
                true_anomaly=round(u, 5),
                time_to_apoapsis=round((math.pi - (u % math.pi)) / omega_orb, 1),
            ),
            engineering=EngineeringState(
                stage=stage,
                total_mass=round(total_mass, 2),
                dry_mass=self._dry_mass,
                thrust=round(thrust, 2),
                available_thrust=avail_thrust,
                specific_impulse=round(isp, 2),
                throttle=throttle,
                g_force=round(g_force, 3),
                dynamic_pressure=round(q, 2),
                mach=round(mach, 2),
                cockpit_temp=round(cockpit_temp, 2),
                cockpit_max_temp=2400.0,
                liquid_fuel_pct=round((self._fuel_mass / self._initial_fuel) * 100.0, 2),
                electric_charge_pct=round(
                    max(20.0, 100.0 - (self._met * 0.02) % 15.0), 2
                ),
            ),
        )


class FlightOrchestrator:
    """Gestiona sesiones de vuelo activas, simulación controlada y control HTTP de ingestion."""

    def __init__(
        self,
        config: FrontendConfig,
        history_repo: FlightHistoryRepository,
        on_reset_live_buffer: Callable[[], None] | None = None,
        producer_factory: Callable[[], Any] | None = None,
        ingestion_http_client: httpx.Client | None = None,
    ) -> None:
        """Inicializa el orquestador con acceso al histórico local y productor Kafka opcional."""
        self._config = config
        self._history_repo = history_repo
        self._on_reset_live_buffer = on_reset_live_buffer
        self._producer_factory = producer_factory
        self._ingestion_http_client = ingestion_http_client
        self._lock = threading.RLock()
        self._active_mission_id: str | None = None
        self._active_source_mode: str | None = None
        self._sim_thread: threading.Thread | None = None
        self._sim_stop_event = threading.Event()
        self._auto_observe_paused: bool = False
        self._last_error: str | None = None

    @property
    def active_mission_id(self) -> str | None:
        """Devuelve el mission_id actualmente en curso si existe."""
        with self._lock:
            return self._active_mission_id

    def set_reset_live_buffer_callback(self, callback: Callable[[], None]) -> None:
        """Registra la función que limpia la estela en vivo al arrancar un vuelo nuevo."""
        with self._lock:
            self._on_reset_live_buffer = callback

    @property
    def is_simulator_running(self) -> bool:
        """Indica si el hilo simulador controlado está emitiendo a telemetria.raw."""
        with self._lock:
            return self._sim_thread is not None and self._sim_thread.is_alive()

    @property
    def ingestion_http_available(self) -> bool:
        """Indica si existe una URL interna configurada para controlar el motor de ingesta."""
        return bool(self._config.ingestion_control_url)

    def get_control_status(self) -> dict[str, Any]:
        """Devuelve un resumen del estado del controlador de vuelos para las plantillas SSR."""
        with self._lock:
            active_flight = (
                self._history_repo.get_flight(self._active_mission_id)
                if self._active_mission_id
                else None
            )
            return {
                "active_mission_id": self._active_mission_id,
                "active_source_mode": self._active_source_mode,
                "active_flight": active_flight,
                "simulator_running": self.is_simulator_running,
                "ingestion_http_available": self.ingestion_http_available,
                "auto_observe_paused": self._auto_observe_paused,
                "last_error": self._last_error,
            }

    def start_flight(self, command: StartFlightCommand) -> FlightSessionRecord:
        """Inicia una nueva sesión de vuelo asignando un único mission_id desde origen."""
        with self._lock:
            if self._active_mission_id is not None:
                self.stop_active_flight(
                    StopFlightCommand(
                        final_status="STOPPED",
                        notes="Detenido automáticamente al iniciar un nuevo vuelo.",
                    )
                )

            now = time.time()
            mission_id = self._generate_mission_id(now)

            if command.source_mode == "INGESTION_ENGINE":
                self._send_ingestion_command(
                    "start",
                    payload={
                        "mission_id": mission_id,
                        "frequency_hz": command.frequency_hz,
                        "reset": True,
                    },
                    strict=True,
                )
            elif command.source_mode in {"SIMULATED_ASCENT", "SIMULATED_ANOMALY"}:
                self._send_ingestion_command("stop", strict=False)

            record = FlightSessionRecord(
                mission_id=mission_id,
                name=command.name,
                source_mode=command.source_mode,
                status="RUNNING",
                body_name="Kerbin",
                notes=command.notes,
                tags=command.source_mode.lower(),
                started_at=now,
                origin="LOCAL",
            )
            self._history_repo.create_flight(record)
            self._active_mission_id = mission_id
            self._active_source_mode = command.source_mode
            self._auto_observe_paused = False
            self._last_error = None

            if self._on_reset_live_buffer is not None:
                self._on_reset_live_buffer()

            if command.source_mode in {"SIMULATED_ASCENT", "SIMULATED_ANOMALY"}:
                self._launch_simulator_thread(command, mission_id)

            return record

    def stop_active_flight(
        self,
        command: StopFlightCommand | None = None,
    ) -> FlightSessionRecord | None:
        """Detiene el simulador o motor de ingesta y cierra el vuelo en el histórico."""
        stop_cmd = command or StopFlightCommand()
        with self._lock:
            self._stop_simulator_thread()
            self._send_ingestion_command("stop", strict=False)

            self._auto_observe_paused = True
            mission_id = self._active_mission_id
            self._active_mission_id = None
            self._active_source_mode = None

        if mission_id is None:
            return None
        return self._history_repo.finish_flight(
            mission_id=mission_id,
            final_status=stop_cmd.final_status,
            notes=stop_cmd.notes or None,
        )

    def ensure_observed_flight(
        self,
        mission_id: str,
        event_timestamp: float,
        body_name: str,
    ) -> str | None:
        """Resuelve la sesión activa utilizando directamente el mission_id procedente de origen."""
        with self._lock:
            if self._auto_observe_paused:
                return None

            if self._active_mission_id == mission_id:
                return mission_id

            if self._active_mission_id is not None:
                if self._active_source_mode != "KAFKA_OBSERVE":
                    return None
                self._history_repo.finish_flight(
                    mission_id=self._active_mission_id,
                    final_status="COMPLETED",
                    notes="Rotación automática detectada por cambio de mission_id en origen.",
                )
                self._active_mission_id = None

            existing = self._history_repo.get_flight(mission_id)
            if existing is None:
                record = FlightSessionRecord(
                    mission_id=mission_id,
                    name=f"Vuelo · {mission_id[-8:]}",
                    source_mode="KAFKA_OBSERVE",
                    status="RUNNING",
                    body_name=body_name,
                    notes="Sesión sincronizada desde telemetria.procesada con mission_id de origen.",
                    tags="kafka, auto",
                    started_at=event_timestamp,
                    origin="LOCAL",
                )
                self._history_repo.create_flight(record)

            self._active_mission_id = mission_id
            self._active_source_mode = "KAFKA_OBSERVE"
            return mission_id

    def shutdown(self) -> None:
        """Detiene hilos en segundo plano al apagar el servidor web."""
        self._stop_simulator_thread()

    def _launch_simulator_thread(self, command: StartFlightCommand, mission_id: str) -> None:
        """Arranca un hilo daemon que emite eventos RawTelemetryEvent a telemetria.raw."""
        self._sim_stop_event.clear()
        simulator = ControlledOrbitalSimulator(
            dt=1.0 / command.frequency_hz,
            inclination_deg=command.inclination_deg,
            target_altitude_km=command.target_altitude_km,
            inject_anomaly=(command.source_mode == "SIMULATED_ANOMALY"),
            mission_id=mission_id,
        )
        interval = 1.0 / command.frequency_hz

        def _worker() -> None:
            producer = self._create_kafka_producer()
            if producer is None:
                self._last_error = (
                    "No se pudo conectar con Kafka para emitir el vuelo simulado en telemetria.raw."
                )
                return
            try:
                while not self._sim_stop_event.is_set():
                    raw_event = simulator.next_event()
                    producer.send(self._config.kafka_raw_topic, raw_event.model_dump())
                    self._sim_stop_event.wait(interval)
            except Exception as exc:
                self._last_error = f"Error emitiendo vuelo simulado: {exc}"
                logger.warning("Hilo simulador detenido por error: %s", exc)
            finally:
                try:
                    producer.flush(timeout=2.0)
                    producer.close(timeout=2.0)
                except Exception:
                    pass

        self._sim_thread = threading.Thread(
            target=_worker,
            name="frontend-flight-simulator",
            daemon=True,
        )
        self._sim_thread.start()

    def _stop_simulator_thread(self) -> None:
        """Señaliza el apagado ordenado del hilo simulador y espera su cierre."""
        self._sim_stop_event.set()
        if self._sim_thread is not None and self._sim_thread.is_alive():
            self._sim_thread.join(timeout=3.0)
        self._sim_thread = None

    def _create_kafka_producer(self) -> Any:
        """Construye un KafkaProducer perezoso tolerante a fallos de conectividad."""
        if self._producer_factory is not None:
            return self._producer_factory()
        try:
            from kafka import KafkaProducer

            return KafkaProducer(
                bootstrap_servers=self._config.kafka_bootstrap_servers,
                value_serializer=lambda payload: json.dumps(payload).encode("utf-8"),
                request_timeout_ms=5000,
                max_block_ms=5000,
            )
        except Exception as exc:
            logger.warning("Productor Kafka no disponible (%s).", exc)
            return None

    def _send_ingestion_command(
        self,
        action: str,
        payload: dict[str, Any] | None = None,
        strict: bool = False,
    ) -> bool:
        """Envía POST /control/{start|stop} al micro servidor HTTP interno de ingestion."""
        base_url = self._config.ingestion_control_url
        if not base_url:
            if strict:
                raise DomainValidationError(
                    "FRONTEND_INGESTION_CONTROL_URL no está configurada para controlar ingestion."
                )
            return False

        endpoint = f"{base_url}/control/{action}"
        try:
            if self._ingestion_http_client is not None:
                response = self._ingestion_http_client.post(
                    endpoint, json=payload or {}, timeout=5.0
                )
            else:
                with httpx.Client(timeout=5.0) as client:
                    response = client.post(endpoint, json=payload or {})

            if 200 <= response.status_code < 300:
                return True

            message = (
                f"El servidor de control de ingestion respondió HTTP {response.status_code} "
                f"al ejecutar '{action}'."
            )
            if strict:
                raise DomainValidationError(message)
            self._last_error = message
            logger.warning(message)
            return False
        except DomainValidationError:
            raise
        except Exception as exc:
            message = f"No se pudo enviar '{action}' al motor de ingesta ({endpoint}): {exc}"
            if strict:
                raise DomainValidationError(message) from exc
            self._last_error = message
            logger.warning(message)
            return False

    @staticmethod
    def _generate_mission_id(timestamp: float) -> str:
        """Genera un identificador trazable compatible con lakehouse_exporter y Databricks."""
        return generate_mission_id(timestamp)
