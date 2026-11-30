"""Pruebas unitarias de contratos, MissionTracker, Parquet, spool offline y orquestador."""

from __future__ import annotations

import importlib.util
import tempfile
import unittest
from pathlib import Path
from typing import Any

from lakehouse_exporter.config import ExporterConfig
from lakehouse_exporter.mission_tracker import MissionTracker

HAS_PYARROW_AND_PYDANTIC = (
    importlib.util.find_spec("pyarrow") is not None
    and importlib.util.find_spec("pydantic") is not None
)


def _sample_event_payload(
    timestamp: float = 1732748400.0,
    mission_time: float = 12.5,
    stage: int = 2,
    vessel_status: str = "FLYING",
) -> dict[str, Any]:
    """Construye un payload fiel a ProcessedTelemetryEvent en etl/models.py."""
    return {
        "timestamp": timestamp,
        "mission_time": mission_time,
        "vessel_status": vessel_status,
        "attitude": {
            "pitch": 78.5,
            "heading": 90.0,
            "roll": 0.0,
            "angle_of_attack": 1.2,
        },
        "kinematics": {
            "latitude": -0.0972,
            "longitude": -74.5577,
            "altitude_asl": 4200.0,
            "altitude_agl": 4130.0,
            "position_eci": (604200.0, 0.0, 0.0),
            "velocity_eci": (180.0, 220.0, 15.0),
            "surface_speed": 265.0,
            "orbital_speed": 284.6,
        },
        "orbital": {
            "body_name": "Kerbin",
            "apoapsis": 35000.0,
            "periapsis": -550000.0,
            "eccentricity": 0.92,
            "inclination": 0.01,
            "semi_major_axis": 342500.0,
            "true_anomaly": 3.1,
            "time_to_apoapsis": 48.0,
        },
        "engineering": {
            "stage": stage,
            "total_mass": 42000.0,
            "dry_mass": 12000.0,
            "thrust": 850000.0,
            "available_thrust": 850000.0,
            "specific_impulse": 310.0,
            "throttle": 1.0,
            "g_force": 2.06,
            "dynamic_pressure": 14500.0,
            "mach": 0.85,
            "cockpit_temp": 345.0,
            "cockpit_max_temp": 2000.0,
            "liquid_fuel_pct": 82.0,
            "electric_charge_pct": 99.5,
        },
        "analytics": {
            "vertical_speed": 180.0,
            "vertical_acceleration": 11.4,
            "mass_flow_rate": 279.6,
            "stage_delta_v": 3808.5,
            "twr": 2.11,
            "specific_orbital_energy": -5804471.0,
            "thermal_stress_index": 0.1725,
        },
    }


class TestExporterConfigAndMissionTracker(unittest.TestCase):
    """Valida configuración desde entorno y rotación persistente de mission_id."""

    def test_config_degraded_without_databricks_credentials(self) -> None:
        """Verifica que sin credenciales de Databricks el modo degradado queda activo."""
        config = ExporterConfig(
            kafka_bootstrap_servers="kafka:29092",
            kafka_topic="telemetria.procesada",
            kafka_group_id="lakehouse_exporter_group",
            kafka_auto_offset_reset="latest",
            databricks_host=None,
            databricks_token=None,
            databricks_volume_path=None,
            exporter_enabled=True,
            mission_id_override=None,
            batch_size=10,
            flush_interval_seconds=5.0,
            local_spool_dir=Path("/tmp/spool"),
            keep_local_copy=False,
            max_retries=2,
            retry_base_delay_seconds=0.1,
        )
        self.assertFalse(config.is_databricks_configured)

    def test_mission_tracker_rotates_on_met_reset_and_persists(self) -> None:
        """Verifica que MissionTracker mantiene ID entre reinicios y rota ante delta_met < 0."""
        with tempfile.TemporaryDirectory() as tmp_dir:
            spool = Path(tmp_dir)
            tracker = MissionTracker(state_dir=spool)
            first_id = tracker.resolve_mission_id(mission_time=10.0, event_timestamp=1732748400.0)
            same_id = tracker.resolve_mission_id(mission_time=10.5, event_timestamp=1732748400.5)
            self.assertEqual(first_id, same_id)

            restarted = MissionTracker(state_dir=spool)
            continued_id = restarted.resolve_mission_id(
                mission_time=11.0, event_timestamp=1732748401.0
            )
            self.assertEqual(first_id, continued_id)

            rotated_id = restarted.resolve_mission_id(
                mission_time=0.1, event_timestamp=1732748500.0
            )
            self.assertNotEqual(first_id, rotated_id)


@unittest.skipUnless(HAS_PYARROW_AND_PYDANTIC, "Requiere pyarrow y pydantic instalados")
class TestParquetAndServiceFlow(unittest.TestCase):
    """Valida serialización Parquet de 50 columnas, degradación offline y flujo completo."""

    def test_flatten_and_write_parquet_preserves_50_columns(self) -> None:
        """Comprueba que el Parquet generado cumple exactamente TELEMETRY_ARROW_SCHEMA."""
        import pyarrow.parquet as pq

        from lakehouse_exporter.contracts import (
            TELEMETRY_ARROW_SCHEMA,
            ProcessedTelemetryEvent,
            flatten_telemetry_event,
        )
        from lakehouse_exporter.parquet_writer import ParquetBatchWriter

        event = ProcessedTelemetryEvent.model_validate(_sample_event_payload())
        row = flatten_telemetry_event(event, mission_id="mission_test_001")
        self.assertEqual(len(row), 50)
        self.assertEqual(len(TELEMETRY_ARROW_SCHEMA), 50)

        with tempfile.TemporaryDirectory() as tmp_dir:
            writer = ParquetBatchWriter(spool_dir=Path(tmp_dir))
            artifact = writer.write_batch([row], mission_id="mission_test_001")
            self.assertTrue(artifact.local_path.exists())
            self.assertEqual(artifact.row_count, 1)
            table = pq.ParquetFile(artifact.local_path).read()
            self.assertEqual(table.schema, TELEMETRY_ARROW_SCHEMA)
            self.assertEqual(table.num_rows, 1)

    def test_service_flushes_and_retains_spool_when_databricks_unavailable(self) -> None:
        """Verifica que el servicio tolera ausencia de Databricks conservando Parquet en spool."""
        from lakehouse_exporter.contracts import ProcessedTelemetryEvent
        from lakehouse_exporter.parquet_writer import ParquetBatchArtifact, ParquetBatchWriter
        from lakehouse_exporter.service import LakehouseExporterService

        class FakeSource:
            """Fuente Kafka simulada para pruebas unitarias deterministas."""

            def __init__(self) -> None:
                """Inicializa contador de commits."""
                self.commit_count = 0

            def poll_events(self, timeout_ms: int, max_records: int) -> list[ProcessedTelemetryEvent]:
                """No emite eventos adicionales en modo push directo."""
                return []

            def commit(self) -> None:
                """Registra una confirmación de offset."""
                self.commit_count += 1

            def close(self) -> None:
                """Cierra sin efectos secundarios."""

        class OfflineUploader:
            """Simula indisponibilidad total de Databricks manteniendo ficheros en spool."""

            def upload_artifact(self, artifact: ParquetBatchArtifact) -> bool:
                """Reporta fallo controlado de subida."""
                return False

            def drain_spool(self, spool_dir: Path) -> int:
                """No drena ficheros mientras está offline."""
                return 0

        with tempfile.TemporaryDirectory() as tmp_dir:
            spool = Path(tmp_dir)
            config = ExporterConfig(
                kafka_bootstrap_servers="kafka:29092",
                kafka_topic="telemetria.procesada",
                kafka_group_id="lakehouse_exporter_group",
                kafka_auto_offset_reset="latest",
                databricks_host=None,
                databricks_token=None,
                databricks_volume_path=None,
                exporter_enabled=False,
                mission_id_override=None,
                batch_size=2,
                flush_interval_seconds=30.0,
                local_spool_dir=spool,
                keep_local_copy=False,
                max_retries=1,
                retry_base_delay_seconds=0.1,
            )
            source = FakeSource()
            writer = ParquetBatchWriter(spool_dir=spool)
            uploader = OfflineUploader()
            tracker = MissionTracker(state_dir=spool)
            service = LakehouseExporterService(
                config=config,
                source=source,
                writer=writer,
                uploader=uploader,
                mission_tracker=tracker,
            )

            events = [
                ProcessedTelemetryEvent.model_validate(
                    _sample_event_payload(timestamp=1732748400.0, mission_time=1.0)
                ),
                ProcessedTelemetryEvent.model_validate(
                    _sample_event_payload(timestamp=1732748400.1, mission_time=1.1)
                ),
            ]
            flushed = service.process_events(events)
            self.assertEqual(flushed, 1)
            self.assertEqual(source.commit_count, 1)
            parquet_files = list(spool.rglob("*.parquet"))
            self.assertEqual(len(parquet_files), 1)


if __name__ == "__main__":
    unittest.main()
