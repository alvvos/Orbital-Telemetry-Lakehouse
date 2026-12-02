"""Pruebas unitarias e integración del módulo frontend MPA (validadores, servicios y rutas)."""

from __future__ import annotations

import importlib.util
import json
import tempfile
import time
import unittest
from pathlib import Path
from typing import Any

import httpx

from frontend.config import FrontendConfig
from frontend.domain.models import FlightSessionRecord
from frontend.services.flight_orchestrator import (
    ControlledOrbitalSimulator,
    FlightOrchestrator,
)
from frontend.services.history_repository import FlightHistoryRepository
from frontend.services.kafka_consumer import LiveTelemetryHub
from frontend.services.model_registry_client import ModelRegistryClient
from frontend.validators.flight_validator import FlightControlValidator
from frontend.validators.history_validator import HistoryAdminValidator
from frontend.validators.model_validator import ModelRegistryValidator
from frontend.validators.telemetry_validator import (
    TelemetryValidationError,
    TelemetryValidator,
)

HAS_FASTAPI = (
    importlib.util.find_spec("fastapi") is not None
    and importlib.util.find_spec("jinja2") is not None
)


def _sample_processed_payload(
    mission_id: str = "mission_20261202T120000Z_test0001",
    timestamp: float = 1732748400.0,
    mission_time: float = 35.0,
    thermal_stress: float = 0.25,
    g_force: float = 2.1,
    vessel_status: str = "FLYING",
) -> dict[str, Any]:
    """Construye un payload válido conforme a ProcessedTelemetryEvent."""
    return {
        "mission_id": mission_id,
        "timestamp": timestamp,
        "mission_time": mission_time,
        "vessel_status": vessel_status,
        "attitude": {
            "pitch": 62.5,
            "heading": 90.0,
            "roll": 0.1,
            "angle_of_attack": 1.1,
        },
        "kinematics": {
            "latitude": 1.25,
            "longitude": -72.1,
            "altitude_asl": 24500.0,
            "altitude_agl": 24435.0,
            "position_eci": (624500.0, 0.0, 0.0),
            "velocity_eci": (280.0, 820.0, 120.0),
            "surface_speed": 760.0,
            "orbital_speed": 874.7,
        },
        "orbital": {
            "body_name": "Kerbin",
            "apoapsis": 68000.0,
            "periapsis": -320000.0,
            "eccentricity": 0.65,
            "inclination": 0.4974,
            "semi_major_axis": 474000.0,
            "true_anomaly": 0.35,
            "time_to_apoapsis": 62.0,
        },
        "engineering": {
            "stage": 2,
            "total_mass": 52000.0,
            "dry_mass": 18000.0,
            "thrust": 1500000.0,
            "available_thrust": 1500000.0,
            "specific_impulse": 305.0,
            "throttle": 1.0,
            "g_force": g_force,
            "dynamic_pressure": 28500.0,
            "mach": 2.23,
            "cockpit_temp": 600.0,
            "cockpit_max_temp": 2400.0,
            "liquid_fuel_pct": 64.0,
            "electric_charge_pct": 98.5,
        },
        "analytics": {
            "vertical_speed": 280.0,
            "vertical_acceleration": 14.2,
            "mass_flow_rate": 501.5,
            "stage_delta_v": 3180.0,
            "twr": 3.18,
            "specific_orbital_energy": -5272198.0,
            "thermal_stress_index": thermal_stress,
        },
    }


def _build_test_config(tmp_dir: Path, databricks_host: str = "", databricks_token: str = "") -> FrontendConfig:
    """Construye una FrontendConfig aislada para pruebas sin Kafka ni Databricks externos."""
    return FrontendConfig(
        host="127.0.0.1",
        port=8000,
        kafka_bootstrap_servers="localhost:9092",
        kafka_processed_topic="telemetria.procesada",
        kafka_raw_topic="telemetria.raw",
        kafka_group_id="test_group",
        kafka_auto_offset_reset="latest",
        sqlite_db_path=tmp_dir / "mission_control.db",
        csrf_secret="test_csrf_secret_for_unit_tests_only",
        csrf_enabled=True,
        databricks_host=databricks_host,
        databricks_token=databricks_token,
        databricks_catalog="workspace",
        databricks_schema="aiops_orbital",
        databricks_model_name="orbital_anomaly_detector",
        databricks_mlflow_experiment="/Shared/aiops_orbital_anomaly_detection",
        databricks_warehouse_id="",
        history_sample_stride=1,
        live_buffer_size=100,
        enable_kafka_consumer=False,
    )


class FakeKafkaProducer:
    """Productor Kafka en memoria para validar la publicación de vuelos simulados."""

    def __init__(self) -> None:
        """Inicializa la lista de mensajes enviados."""
        self.sent: list[tuple[str, dict[str, Any]]] = []

    def send(self, topic: str, payload: dict[str, Any]) -> None:
        """Registra el evento enviado sin abrir sockets."""
        self.sent.append((topic, payload))

    def flush(self, timeout: float = 2.0) -> None:
        """Método no operativo compatible con KafkaProducer."""

    def close(self, timeout: float = 2.0) -> None:
        """Método no operativo compatible con KafkaProducer."""


class FrontendValidatorsTestCase(unittest.TestCase):
    """Pruebas unitarias de los cuatro validadores de dominio y firmas CSRF."""

    def test_telemetry_validator_accepts_valid_and_rejects_nan(self) -> None:
        """Valida parsing estricto de ProcessedTelemetryEvent y rechazo de NaN."""
        payload = _sample_processed_payload()
        event = TelemetryValidator.parse_message(json.dumps(payload).encode("utf-8"))
        point = TelemetryValidator.to_trajectory_point(event, anomaly_score=0.09, is_anomaly=False)
        self.assertEqual(point.body_name, "Kerbin")
        self.assertAlmostEqual(point.altitude_asl, 24500.0)

        broken = _sample_processed_payload()
        broken["kinematics"]["altitude_asl"] = float("nan")
        with self.assertRaises(TelemetryValidationError):
            TelemetryValidator.parse_message(broken)

    def test_flight_validator_enforces_physical_bounds(self) -> None:
        """Rechaza frecuencias, inclinaciones o nombres fuera de contrato."""
        cmd = FlightControlValidator.validate_start(
            name="  Mision Kerbin LEO  ",
            source_mode="SIMULATED_ASCENT",
            frequency_hz="10",
            inclination_deg="28.5",
            target_altitude_km="120",
        )
        self.assertEqual(cmd.name, "Mision Kerbin LEO")
        self.assertEqual(cmd.target_altitude_km, 120.0)

        with self.assertRaises(ValueError):
            FlightControlValidator.validate_start(
                name="ab",
                source_mode="SIMULATED_ASCENT",
            )
        with self.assertRaises(ValueError):
            FlightControlValidator.validate_start(
                name="Vuelo valido",
                source_mode="SIMULATED_ASCENT",
                frequency_hz="50",
            )

    def test_history_and_model_validators(self) -> None:
        """Bloquea path traversal en mission_id y valida versiones/umbrales de modelos."""
        self.assertEqual(
            HistoryAdminValidator.validate_mission_id("mission_20261201T000000Z_abc12345"),
            "mission_20261201T000000Z_abc12345",
        )
        with self.assertRaises(ValueError):
            HistoryAdminValidator.validate_mission_id("../etc/passwd")

        self.assertEqual(HistoryAdminValidator.validate_export_format("CSV"), "csv")
        with self.assertRaises(ValueError):
            HistoryAdminValidator.validate_export_format("xml")

        self.assertEqual(ModelRegistryValidator.validate_version("3"), "3")
        with self.assertRaises(ValueError):
            ModelRegistryValidator.validate_version("v3;DROP")

        params = ModelRegistryValidator.validate_filter_params(threshold="-0.05", mission_id="mission_1")
        self.assertAlmostEqual(params.threshold, -0.05)

    @unittest.skipUnless(HAS_FASTAPI, "Requiere starlette/fastapi instalados.")
    def test_csrf_token_signing_and_verification(self) -> None:
        """Comprueba integridad criptográfica del token CSRF double-submit."""
        from frontend.middlewares.csrf import sign_csrf_token, verify_csrf_token

        secret = "unit_test_secret_key"
        token = sign_csrf_token("0123456789abcdef0123456789abcdef", secret)
        self.assertTrue(verify_csrf_token(token, secret))
        self.assertFalse(verify_csrf_token(token + "x", secret))
        self.assertFalse(verify_csrf_token(token, "wrong_secret"))


class FrontendServicesTestCase(unittest.TestCase):
    """Pruebas del repositorio histórico SQLite, orquestador, hub Kafka y Model Registry."""

    def test_history_crud_and_export(self) -> None:
        """Verifica ciclo CRUD completo, KPIs agregados y exportación JSON/CSV."""
        with tempfile.TemporaryDirectory() as tmp:
            repo = FlightHistoryRepository(Path(tmp) / "history.db")
            try:
                flight = FlightSessionRecord(
                    mission_id="mission_test_001",
                    name="Vuelo Prueba 1",
                    source_mode="SIMULATED_ASCENT",
                    status="RUNNING",
                    started_at=1732748400.0,
                )
                repo.create_flight(flight)

                ev1 = TelemetryValidator.parse_message(_sample_processed_payload(mission_time=10.0))
                ev2 = TelemetryValidator.parse_message(
                    _sample_processed_payload(
                        timestamp=1732748410.0,
                        mission_time=160.0,
                        vessel_status="ORBITING",
                        thermal_stress=0.82,
                    )
                )
                repo.record_telemetry_point(
                    "mission_test_001",
                    TelemetryValidator.to_trajectory_point(ev1, anomaly_score=0.11, is_anomaly=False),
                    store_sample=True,
                )
                repo.record_telemetry_point(
                    "mission_test_001",
                    TelemetryValidator.to_trajectory_point(ev2, anomaly_score=-0.15, is_anomaly=True),
                    store_sample=True,
                )

                updated = repo.update_flight_metadata(
                    mission_id="mission_test_001",
                    name="Vuelo Orbital Validado",
                    status="COMPLETED",
                    tags="orbital, kerbin",
                    notes="Prueba completada correctamente.",
                )
                self.assertIsNotNone(updated)
                assert updated is not None
                self.assertTrue(updated.reached_orbit)
                self.assertEqual(updated.anomaly_count, 1)
                self.assertEqual(updated.name, "Vuelo Orbital Validado")

                trajectory = repo.get_trajectory("mission_test_001")
                self.assertEqual(len(trajectory), 2)

                exported_json = repo.export_flight_json("mission_test_001")
                exported_csv = repo.export_flight_csv("mission_test_001")
                self.assertIsNotNone(exported_json)
                self.assertIsNotNone(exported_csv)
                assert exported_json is not None and exported_csv is not None
                self.assertIn("Vuelo Orbital Validado", exported_json)
                self.assertIn("position_eci_x", exported_csv)

                self.assertTrue(repo.delete_flight("mission_test_001"))
                self.assertIsNone(repo.get_flight("mission_test_001"))
            finally:
                repo.close()

    def test_simulator_orchestrator_and_live_hub(self) -> None:
        """Comprueba arranque/parada de vuelos simulados y recepción en LiveTelemetryHub."""
        with tempfile.TemporaryDirectory() as tmp:
            config = _build_test_config(Path(tmp))
            repo = FlightHistoryRepository(config.sqlite_db_path)
            model_client = ModelRegistryClient(config)
            fake_producer = FakeKafkaProducer()
            orchestrator = FlightOrchestrator(
                config=config,
                history_repo=repo,
                producer_factory=lambda: fake_producer,
            )
            hub = LiveTelemetryHub(
                config=config,
                history_repo=repo,
                orchestrator=orchestrator,
                model_client=model_client,
            )
            orchestrator.set_reset_live_buffer_callback(hub.reset_live_buffer)

            try:
                sim = ControlledOrbitalSimulator(dt=0.5, inject_anomaly=True)
                raw_ev = sim.next_event()
                self.assertEqual(raw_ev.orbital.body_name, "Kerbin")

                cmd = FlightControlValidator.validate_start(
                    name="Vuelo Simulado Test",
                    source_mode="SIMULATED_ASCENT",
                    frequency_hz=20.0,
                )
                session = orchestrator.start_flight(cmd)
                self.assertEqual(session.status, "RUNNING")
                time.sleep(0.15)
                self.assertGreater(len(fake_producer.sent), 0)
                self.assertEqual(fake_producer.sent[0][0], "telemetria.raw")
                self.assertEqual(fake_producer.sent[0][1]["mission_id"], session.mission_id)

                nominal_pt = hub.ingest_raw_message(
                    _sample_processed_payload(
                        mission_id=session.mission_id, thermal_stress=0.2
                    )
                )
                anom_pt = hub.ingest_raw_message(
                    _sample_processed_payload(
                        mission_id=session.mission_id,
                        timestamp=1732748402.0,
                        mission_time=50.0,
                        thermal_stress=0.92,
                        g_force=7.2,
                    )
                )
                # Mensaje ajeno con otro mission_id no contamina la sesión controlada activa.
                stray_pt = hub.ingest_raw_message(
                    _sample_processed_payload(
                        mission_id="mission_other_stray",
                        timestamp=1732748403.0,
                        mission_time=51.0,
                    )
                )
                self.assertIsNotNone(nominal_pt)
                self.assertIsNotNone(anom_pt)
                self.assertIsNone(stray_pt)
                assert nominal_pt is not None and anom_pt is not None
                self.assertFalse(nominal_pt.is_anomaly)
                self.assertTrue(anom_pt.is_anomaly)

                stopped = orchestrator.stop_active_flight()
                self.assertIsNotNone(stopped)
                assert stopped is not None
                self.assertEqual(stopped.status, "STOPPED")
                self.assertEqual(stopped.anomaly_count, 1)

                # Un mensaje residual tras detener el vuelo no debe crear un vuelo nuevo.
                trailing = hub.ingest_raw_message(
                    _sample_processed_payload(
                        mission_id=session.mission_id, mission_time=55.0
                    )
                )
                self.assertIsNone(trailing)
                self.assertIsNone(orchestrator.active_mission_id)
                self.assertEqual(len(repo.list_flights(limit=10)), 1)
            finally:
                orchestrator.shutdown()
                repo.close()

    def test_ingestion_http_control_start_and_stop(self) -> None:
        """Verifica que el orquestador envía el mission_id unificado al micro servidor HTTP."""
        recorded_calls: list[tuple[str, str, dict]] = []

        def _handler(request: httpx.Request) -> httpx.Response:
            body = json.loads(request.content.decode("utf-8")) if request.content else {}
            recorded_calls.append((request.method, request.url.path, body))
            return httpx.Response(200, json={"ok": True})

        with tempfile.TemporaryDirectory() as tmp:
            base_cfg = _build_test_config(Path(tmp))
            cfg = FrontendConfig(
                **{
                    **base_cfg.__dict__,
                    "ingestion_control_url": "http://ingestion:8001",
                }
            )
            repo = FlightHistoryRepository(cfg.sqlite_db_path)
            http_client = httpx.Client(transport=httpx.MockTransport(_handler))
            orchestrator = FlightOrchestrator(
                config=cfg,
                history_repo=repo,
                ingestion_http_client=http_client,
            )
            try:
                cmd = FlightControlValidator.validate_start(
                    name="Vuelo Motor Ingesta",
                    source_mode="INGESTION_ENGINE",
                    frequency_hz=12.0,
                )
                session = orchestrator.start_flight(cmd)
                self.assertEqual(session.source_mode, "INGESTION_ENGINE")
                self.assertEqual(recorded_calls[-1][0], "POST")
                self.assertEqual(recorded_calls[-1][1], "/control/start")
                self.assertEqual(recorded_calls[-1][2]["frequency_hz"], 12.0)
                self.assertEqual(recorded_calls[-1][2]["mission_id"], session.mission_id)

                orchestrator.stop_active_flight()
                self.assertEqual(recorded_calls[-1][1], "/control/stop")
                self.assertIsNone(
                    orchestrator.ensure_observed_flight(
                        mission_id=session.mission_id,
                        event_timestamp=time.time(),
                        body_name="Kerbin",
                    )
                )
            finally:
                orchestrator.shutdown()
                http_client.close()
                repo.close()

    def test_model_registry_client_mocked_and_offline(self) -> None:
        """Verifica conexión REST a Unity Catalog + MLflow y degradación elegante offline."""
        with tempfile.TemporaryDirectory() as tmp:
            offline_cfg = _build_test_config(Path(tmp))
            offline_client = ModelRegistryClient(offline_cfg)
            offline_snap = offline_client.get_snapshot(force_refresh=True)
            self.assertFalse(offline_snap.connected)

            def _mock_handler(request: httpx.Request) -> httpx.Response:
                path = request.url.path
                if path.endswith("/versions"):
                    return httpx.Response(
                        200,
                        json={
                            "model_versions": [
                                {
                                    "version": 2,
                                    "status": "READY",
                                    "run_id": "run_abc123456789",
                                    "created_at": 1732748400000,
                                }
                            ]
                        },
                    )
                if "/unity-catalog/models/" in path:
                    return httpx.Response(
                        200,
                        json={"aliases": [{"alias_name": "champion", "version_num": 2}]},
                    )
                if path.endswith("/experiments/get-by-name"):
                    return httpx.Response(
                        200,
                        json={"experiment": {"experiment_id": "42"}},
                    )
                if path.endswith("/runs/search"):
                    return httpx.Response(
                        200,
                        json={
                            "runs": [
                                {
                                    "info": {
                                        "run_id": "run_abc123456789",
                                        "run_name": "isolation_forest_orbital_anomalies",
                                        "status": "FINISHED",
                                    },
                                    "data": {
                                        "params": [{"key": "gold_delta_version", "value": "7"}],
                                        "metrics": [
                                            {"key": "test_anomaly_rate", "value": 0.048},
                                            {"key": "test_score_p50", "value": 0.14},
                                        ],
                                    },
                                }
                            ]
                        },
                    )
                return httpx.Response(404)

            online_cfg = _build_test_config(
                Path(tmp),
                databricks_host="https://example.cloud.databricks.com",
                databricks_token="test_token_value",
            )
            mock_http = httpx.Client(
                base_url=online_cfg.databricks_host,
                transport=httpx.MockTransport(_mock_handler),
            )
            try:
                online_client = ModelRegistryClient(online_cfg, http_client=mock_http)
                snap = online_client.get_snapshot(force_refresh=True)
                self.assertTrue(snap.connected)
                self.assertEqual(len(snap.versions), 1)
                self.assertEqual(snap.versions[0].aliases, ["champion"])
                self.assertIsNotNone(snap.latest_run)
                assert snap.latest_run is not None
                self.assertEqual(snap.latest_run.params["gold_delta_version"], "7")
            finally:
                mock_http.close()


@unittest.skipUnless(HAS_FASTAPI, "Requiere fastapi y jinja2 instalados para pruebas HTTP.")
class FrontendHttpIntegrationTestCase(unittest.TestCase):
    """Pruebas HTTP end-to-end de routers, middlewares (CSRF/headers) y vistas SSR."""

    def test_mpa_routes_csrf_and_history_lifecycle(self) -> None:
        """Verifica SSR HTML, cabeceras de seguridad, rechazo CSRF y ciclo de vuelo."""
        from fastapi.testclient import TestClient

        from frontend.main import create_app

        with tempfile.TemporaryDirectory() as tmp:
            config = _build_test_config(Path(tmp))
            app = create_app(config=config)
            with TestClient(app) as client:
                home = client.get("/")
                self.assertEqual(home.status_code, 200)
                self.assertIn("X-Request-ID", home.headers)
                self.assertEqual(home.headers.get("X-Content-Type-Options"), "nosniff")
                self.assertIn("AIOps Orbital", home.text)

                csrf_cookie = home.cookies.get("aiops_csrf_token")
                self.assertTrue(csrf_cookie)

                blocked = client.post(
                    "/flights/start",
                    data={"name": "Sin CSRF", "source_mode": "KAFKA_OBSERVE"},
                )
                self.assertEqual(blocked.status_code, 403)

                started = client.post(
                    "/flights/start",
                    data={
                        "csrf_token": csrf_cookie,
                        "name": "Mision MPA Integracion",
                        "source_mode": "KAFKA_OBSERVE",
                        "frequency_hz": "10",
                        "inclination_deg": "28.5",
                        "target_altitude_km": "100",
                    },
                    follow_redirects=False,
                )
                self.assertEqual(started.status_code, 303)

                health = client.get("/health")
                self.assertEqual(health.status_code, 200)
                self.assertEqual(health.json()["status"], "ok")
                self.assertIsNotNone(health.json()["active_mission_id"])

                models_page = client.get("/models")
                self.assertEqual(models_page.status_code, 200)
                self.assertIn("Model Registry", models_page.text)


if __name__ == "__main__":
    unittest.main()
