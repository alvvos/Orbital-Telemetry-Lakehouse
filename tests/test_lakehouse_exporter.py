"""Pruebas unitarias de contratos, Parquet, spool offline y orquestador con mission_id de origen."""

from __future__ import annotations

import importlib.util
import tempfile
import unittest
from pathlib import Path
from typing import Any

from lakehouse_exporter.config import ExporterConfig

HAS_PYARROW_AND_PYDANTIC = (
    importlib.util.find_spec("pyarrow") is not None
    and importlib.util.find_spec("pydantic") is not None
)


def _sample_event_payload(
    mission_id: str = "mission_20261202T120000Z_abc12345",
    timestamp: float = 1732748400.0,
    mission_time: float = 12.5,
    stage: int = 2,
    vessel_status: str = "FLYING",
) -> dict[str, Any]:
    """Construye un payload fiel a ProcessedTelemetryEvent con mission_id generado en origen."""
    return {
        "mission_id": mission_id,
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


class TestExporterConfig(unittest.TestCase):
    """Valida configuración tipada desde entorno."""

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
            batch_size=10,
            flush_interval_seconds=5.0,
            local_spool_dir=Path("/tmp/spool"),
            keep_local_copy=False,
            max_retries=2,
            retry_base_delay_seconds=0.1,
        )
        self.assertFalse(config.is_databricks_configured)


@unittest.skipUnless(HAS_PYARROW_AND_PYDANTIC, "Requiere pyarrow y pydantic instalados")
class TestParquetAndServiceFlow(unittest.TestCase):
    """Valida serialización Parquet de 50 columnas, degradación offline y separación por mission_id."""

    def test_flatten_and_write_parquet_preserves_50_columns(self) -> None:
        """Comprueba que el Parquet generado cumple TELEMETRY_ARROW_SCHEMA con mission_id de origen."""
        import pyarrow.parquet as pq

        from lakehouse_exporter.contracts import (
            TELEMETRY_ARROW_SCHEMA,
            ProcessedTelemetryEvent,
            flatten_telemetry_event,
        )
        from lakehouse_exporter.parquet_writer import ParquetBatchWriter

        event = ProcessedTelemetryEvent.model_validate(
            _sample_event_payload(mission_id="mission_test_001")
        )
        row = flatten_telemetry_event(event)
        self.assertEqual(row["mission_id"], "mission_test_001")
        self.assertEqual(len(row), 50)
        self.assertEqual(len(TELEMETRY_ARROW_SCHEMA), 50)

        with tempfile.TemporaryDirectory() as tmp_dir:
            writer = ParquetBatchWriter(spool_dir=Path(tmp_dir))
            artifact = writer.write_batch([row], mission_id=event.mission_id)
            self.assertTrue(artifact.local_path.exists())
            self.assertEqual(artifact.row_count, 1)
            table = pq.ParquetFile(artifact.local_path).read()
            self.assertEqual(table.schema, TELEMETRY_ARROW_SCHEMA)
            self.assertEqual(table.num_rows, 1)
            self.assertEqual(table.column("mission_id").to_pylist(), ["mission_test_001"])

    def test_service_flushes_on_batch_and_origin_mission_id_change(self) -> None:
        """Verifica flush al cambiar mission_id en origen y retención en spool offline."""
        from lakehouse_exporter.contracts import ProcessedTelemetryEvent
        from lakehouse_exporter.parquet_writer import ParquetBatchArtifact, ParquetBatchWriter
        from lakehouse_exporter.service import LakehouseExporterService

        class FakeSource:
            """Fuente Kafka simulada para pruebas unitarias deterministas."""

            def __init__(self) -> None:
                self.commit_count = 0

            def poll_events(self, timeout_ms: int, max_records: int) -> list[ProcessedTelemetryEvent]:
                return []

            def commit(self) -> None:
                self.commit_count += 1

            def close(self) -> None:
                pass

        class OfflineUploader:
            """Simula indisponibilidad total de Databricks manteniendo ficheros en spool."""

            def upload_artifact(self, artifact: ParquetBatchArtifact) -> bool:
                return False

            def drain_spool(self, spool_dir: Path) -> int:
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
                batch_size=5,
                flush_interval_seconds=30.0,
                local_spool_dir=spool,
                keep_local_copy=False,
                max_retries=1,
                retry_base_delay_seconds=0.1,
            )
            source = FakeSource()
            writer = ParquetBatchWriter(spool_dir=spool)
            uploader = OfflineUploader()
            service = LakehouseExporterService(
                config=config,
                source=source,
                writer=writer,
                uploader=uploader,
            )

            events = [
                ProcessedTelemetryEvent.model_validate(
                    _sample_event_payload(
                        mission_id="mission_origin_A",
                        timestamp=1732748400.0,
                        mission_time=1.0,
                    )
                ),
                ProcessedTelemetryEvent.model_validate(
                    _sample_event_payload(
                        mission_id="mission_origin_B",
                        timestamp=1732748410.0,
                        mission_time=0.1,
                    )
                ),
            ]
            flushed = service.process_events(events)
            self.assertEqual(flushed, 1)
            self.assertTrue(service.flush_buffer(commit_offsets=True))
            self.assertEqual(source.commit_count, 1)
            parquet_files = sorted(spool.rglob("*.parquet"))
            self.assertEqual(len(parquet_files), 2)
            self.assertTrue(any("mission_origin_A" in str(p) for p in parquet_files))
            self.assertTrue(any("mission_origin_B" in str(p) for p in parquet_files))


if __name__ == "__main__":
    unittest.main()
