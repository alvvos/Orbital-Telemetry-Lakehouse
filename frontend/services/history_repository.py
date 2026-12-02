"""Repositorio SQLite thread-safe para la administración del histórico de vuelos y replay 3D."""

from __future__ import annotations

import csv
import io
import json
import sqlite3
import threading
import time
from pathlib import Path

from frontend.domain.models import FlightSessionRecord, FlightTrajectoryPoint

SCHEMA_SQL: str = """
PRAGMA foreign_keys = ON;
PRAGMA journal_mode = WAL;

CREATE TABLE IF NOT EXISTS flights (
    mission_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    source_mode TEXT NOT NULL,
    status TEXT NOT NULL,
    body_name TEXT NOT NULL DEFAULT 'Kerbin',
    notes TEXT NOT NULL DEFAULT '',
    tags TEXT NOT NULL DEFAULT '',
    started_at REAL NOT NULL,
    ended_at REAL,
    duration_met_s REAL NOT NULL DEFAULT 0.0,
    sample_count INTEGER NOT NULL DEFAULT 0,
    max_altitude_asl_m REAL NOT NULL DEFAULT 0.0,
    max_orbital_speed_ms REAL NOT NULL DEFAULT 0.0,
    max_dynamic_pressure_pa REAL NOT NULL DEFAULT 0.0,
    max_thermal_stress_index REAL NOT NULL DEFAULT 0.0,
    max_g_force REAL NOT NULL DEFAULT 0.0,
    min_liquid_fuel_pct REAL NOT NULL DEFAULT 100.0,
    final_specific_orbital_energy REAL NOT NULL DEFAULT 0.0,
    reached_orbit INTEGER NOT NULL DEFAULT 0,
    anomaly_count INTEGER NOT NULL DEFAULT 0,
    min_anomaly_score REAL,
    origin TEXT NOT NULL DEFAULT 'LOCAL'
);

CREATE TABLE IF NOT EXISTS trajectory_points (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    mission_id TEXT NOT NULL,
    timestamp REAL NOT NULL,
    mission_time REAL NOT NULL,
    vessel_status TEXT NOT NULL,
    body_name TEXT NOT NULL,
    stage INTEGER NOT NULL,
    position_eci_x REAL NOT NULL,
    position_eci_y REAL NOT NULL,
    position_eci_z REAL NOT NULL,
    velocity_eci_x REAL NOT NULL,
    velocity_eci_y REAL NOT NULL,
    velocity_eci_z REAL NOT NULL,
    latitude REAL NOT NULL,
    longitude REAL NOT NULL,
    altitude_asl REAL NOT NULL,
    orbital_speed REAL NOT NULL,
    surface_speed REAL NOT NULL,
    vertical_speed REAL NOT NULL,
    vertical_acceleration REAL NOT NULL,
    pitch REAL NOT NULL,
    heading REAL NOT NULL,
    roll REAL NOT NULL,
    angle_of_attack REAL NOT NULL,
    apoapsis REAL NOT NULL,
    periapsis REAL NOT NULL,
    eccentricity REAL NOT NULL,
    inclination REAL NOT NULL,
    semi_major_axis REAL NOT NULL,
    true_anomaly REAL NOT NULL,
    g_force REAL NOT NULL,
    dynamic_pressure REAL NOT NULL,
    mach REAL NOT NULL,
    thermal_stress_index REAL NOT NULL,
    cockpit_temp REAL NOT NULL,
    cockpit_max_temp REAL NOT NULL,
    liquid_fuel_pct REAL NOT NULL,
    electric_charge_pct REAL NOT NULL,
    twr REAL NOT NULL,
    stage_delta_v REAL NOT NULL,
    specific_orbital_energy REAL NOT NULL,
    anomaly_score REAL,
    is_anomaly INTEGER NOT NULL DEFAULT 0,
    FOREIGN KEY (mission_id) REFERENCES flights (mission_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_trajectory_mission_met
ON trajectory_points (mission_id, mission_time);
"""


class FlightHistoryRepository:
    """Almacén local SQLite para gestionar vuelos, KPIs y trayectorias 3D offline."""

    def __init__(self, db_path: Path) -> None:
        """Inicializa el esquema SQLite en el directorio indicado."""
        self._db_path = db_path
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(str(self._db_path), check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            self._conn.executescript(SCHEMA_SQL)
            self._conn.commit()

    def close(self) -> None:
        """Cierra de forma segura la conexión SQLite."""
        with self._lock:
            self._conn.close()

    def create_flight(self, record: FlightSessionRecord) -> FlightSessionRecord:
        """Inserta una nueva sesión de vuelo en el histórico local."""
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO flights (
                    mission_id, name, source_mode, status, body_name, notes, tags,
                    started_at, ended_at, duration_met_s, sample_count,
                    max_altitude_asl_m, max_orbital_speed_ms, max_dynamic_pressure_pa,
                    max_thermal_stress_index, max_g_force, min_liquid_fuel_pct,
                    final_specific_orbital_energy, reached_orbit, anomaly_count,
                    min_anomaly_score, origin
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    record.mission_id,
                    record.name,
                    record.source_mode,
                    record.status,
                    record.body_name,
                    record.notes,
                    record.tags,
                    record.started_at,
                    record.ended_at,
                    record.duration_met_s,
                    record.sample_count,
                    record.max_altitude_asl_m,
                    record.max_orbital_speed_ms,
                    record.max_dynamic_pressure_pa,
                    record.max_thermal_stress_index,
                    record.max_g_force,
                    record.min_liquid_fuel_pct,
                    record.final_specific_orbital_energy,
                    int(record.reached_orbit),
                    record.anomaly_count,
                    record.min_anomaly_score,
                    record.origin,
                ),
            )
            self._conn.commit()
        return record

    def upsert_external_flight(self, record: FlightSessionRecord) -> None:
        """Sincroniza metadatos resumidos procedentes de Databricks sin sobrescribir vuelos locales."""
        with self._lock:
            existing = self._conn.execute(
                "SELECT origin FROM flights WHERE mission_id = ?",
                (record.mission_id,),
            ).fetchone()
            if existing is not None and existing["origin"] == "LOCAL":
                return
            self._conn.execute(
                """
                INSERT INTO flights (
                    mission_id, name, source_mode, status, body_name, notes, tags,
                    started_at, ended_at, duration_met_s, sample_count,
                    max_altitude_asl_m, max_orbital_speed_ms, max_dynamic_pressure_pa,
                    max_thermal_stress_index, max_g_force, min_liquid_fuel_pct,
                    final_specific_orbital_energy, reached_orbit, anomaly_count,
                    min_anomaly_score, origin
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(mission_id) DO UPDATE SET
                    duration_met_s = excluded.duration_met_s,
                    sample_count = excluded.sample_count,
                    max_altitude_asl_m = excluded.max_altitude_asl_m,
                    max_dynamic_pressure_pa = excluded.max_dynamic_pressure_pa,
                    max_thermal_stress_index = excluded.max_thermal_stress_index,
                    max_g_force = excluded.max_g_force,
                    min_liquid_fuel_pct = excluded.min_liquid_fuel_pct,
                    final_specific_orbital_energy = excluded.final_specific_orbital_energy,
                    reached_orbit = excluded.reached_orbit,
                    anomaly_count = excluded.anomaly_count,
                    min_anomaly_score = excluded.min_anomaly_score
                """,
                (
                    record.mission_id,
                    record.name,
                    record.source_mode,
                    record.status,
                    record.body_name,
                    record.notes,
                    record.tags,
                    record.started_at,
                    record.ended_at,
                    record.duration_met_s,
                    record.sample_count,
                    record.max_altitude_asl_m,
                    record.max_orbital_speed_ms,
                    record.max_dynamic_pressure_pa,
                    record.max_thermal_stress_index,
                    record.max_g_force,
                    record.min_liquid_fuel_pct,
                    record.final_specific_orbital_energy,
                    int(record.reached_orbit),
                    record.anomaly_count,
                    record.min_anomaly_score,
                    record.origin,
                ),
            )
            self._conn.commit()

    def record_telemetry_point(
        self,
        mission_id: str,
        point: FlightTrajectoryPoint,
        store_sample: bool = True,
    ) -> None:
        """Actualiza KPIs agregados del vuelo y persiste el punto 3D cuando corresponde."""
        with self._lock:
            row = self._conn.execute(
                """
                SELECT
                    duration_met_s, sample_count, max_altitude_asl_m, max_orbital_speed_ms,
                    max_dynamic_pressure_pa, max_thermal_stress_index, max_g_force,
                    min_liquid_fuel_pct, reached_orbit, anomaly_count, min_anomaly_score
                FROM flights
                WHERE mission_id = ?
                """,
                (mission_id,),
            ).fetchone()
            if row is None:
                return

            sample_count = int(row["sample_count"]) + 1
            duration_met_s = max(float(row["duration_met_s"]), point.mission_time)
            max_alt = max(float(row["max_altitude_asl_m"]), point.altitude_asl)
            max_spd = max(float(row["max_orbital_speed_ms"]), point.orbital_speed)
            max_q = max(float(row["max_dynamic_pressure_pa"]), point.dynamic_pressure)
            max_therm = max(
                float(row["max_thermal_stress_index"]), point.thermal_stress_index
            )
            max_g = max(float(row["max_g_force"]), point.g_force)
            min_fuel = min(float(row["min_liquid_fuel_pct"]), point.liquid_fuel_pct)
            reached_orbit = int(
                bool(row["reached_orbit"]) or point.vessel_status.upper() == "ORBITING"
            )
            anomaly_count = int(row["anomaly_count"]) + (1 if point.is_anomaly else 0)
            prev_min_score = row["min_anomaly_score"]
            if point.anomaly_score is not None:
                min_score = (
                    point.anomaly_score
                    if prev_min_score is None
                    else min(float(prev_min_score), point.anomaly_score)
                )
            else:
                min_score = prev_min_score

            self._conn.execute(
                """
                UPDATE flights SET
                    body_name = ?,
                    duration_met_s = ?,
                    sample_count = ?,
                    max_altitude_asl_m = ?,
                    max_orbital_speed_ms = ?,
                    max_dynamic_pressure_pa = ?,
                    max_thermal_stress_index = ?,
                    max_g_force = ?,
                    min_liquid_fuel_pct = ?,
                    final_specific_orbital_energy = ?,
                    reached_orbit = ?,
                    anomaly_count = ?,
                    min_anomaly_score = ?
                WHERE mission_id = ?
                """,
                (
                    point.body_name,
                    duration_met_s,
                    sample_count,
                    max_alt,
                    max_spd,
                    max_q,
                    max_therm,
                    max_g,
                    min_fuel,
                    point.specific_orbital_energy,
                    reached_orbit,
                    anomaly_count,
                    min_score,
                    mission_id,
                ),
            )

            if store_sample or point.is_anomaly:
                self._conn.execute(
                    """
                    INSERT INTO trajectory_points (
                        mission_id, timestamp, mission_time, vessel_status, body_name, stage,
                        position_eci_x, position_eci_y, position_eci_z,
                        velocity_eci_x, velocity_eci_y, velocity_eci_z,
                        latitude, longitude, altitude_asl, orbital_speed, surface_speed,
                        vertical_speed, vertical_acceleration, pitch, heading, roll,
                        angle_of_attack, apoapsis, periapsis, eccentricity, inclination,
                        semi_major_axis, true_anomaly, g_force, dynamic_pressure, mach,
                        thermal_stress_index, cockpit_temp, cockpit_max_temp,
                        liquid_fuel_pct, electric_charge_pct, twr, stage_delta_v,
                        specific_orbital_energy, anomaly_score, is_anomaly
                    ) VALUES (
                        ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                        ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
                    )
                    """,
                    (
                        mission_id,
                        point.timestamp,
                        point.mission_time,
                        point.vessel_status,
                        point.body_name,
                        point.stage,
                        point.position_eci_x,
                        point.position_eci_y,
                        point.position_eci_z,
                        point.velocity_eci_x,
                        point.velocity_eci_y,
                        point.velocity_eci_z,
                        point.latitude,
                        point.longitude,
                        point.altitude_asl,
                        point.orbital_speed,
                        point.surface_speed,
                        point.vertical_speed,
                        point.vertical_acceleration,
                        point.pitch,
                        point.heading,
                        point.roll,
                        point.angle_of_attack,
                        point.apoapsis,
                        point.periapsis,
                        point.eccentricity,
                        point.inclination,
                        point.semi_major_axis,
                        point.true_anomaly,
                        point.g_force,
                        point.dynamic_pressure,
                        point.mach,
                        point.thermal_stress_index,
                        point.cockpit_temp,
                        point.cockpit_max_temp,
                        point.liquid_fuel_pct,
                        point.electric_charge_pct,
                        point.twr,
                        point.stage_delta_v,
                        point.specific_orbital_energy,
                        point.anomaly_score,
                        int(point.is_anomaly),
                    ),
                )
            self._conn.commit()

    def finish_flight(
        self,
        mission_id: str,
        final_status: str = "STOPPED",
        notes: str | None = None,
        ended_at: float | None = None,
    ) -> FlightSessionRecord | None:
        """Cierra una sesión de vuelo activa registrando marca de fin y estado final."""
        close_ts = ended_at if ended_at is not None else time.time()
        with self._lock:
            existing = self.get_flight(mission_id)
            if existing is None:
                return None
            merged_notes = existing.notes
            if notes:
                merged_notes = f"{existing.notes}\n{notes}".strip() if existing.notes else notes
            self._conn.execute(
                """
                UPDATE flights
                SET status = ?, ended_at = ?, notes = ?
                WHERE mission_id = ?
                """,
                (final_status, close_ts, merged_notes, mission_id),
            )
            self._conn.commit()
        return self.get_flight(mission_id)

    def list_flights(
        self,
        search: str = "",
        status: str = "ALL",
        origin: str = "ALL",
        limit: int = 50,
    ) -> list[FlightSessionRecord]:
        """Consulta vuelos filtrados por texto, estado y origen ordenados por fecha reciente."""
        clauses: list[str] = []
        params: list[object] = []

        if search:
            like_term = f"%{search}%"
            clauses.append(
                "(mission_id LIKE ? OR name LIKE ? OR tags LIKE ? OR notes LIKE ?)"
            )
            params.extend([like_term, like_term, like_term, like_term])
        if status and status != "ALL":
            clauses.append("status = ?")
            params.append(status)
        if origin and origin != "ALL":
            clauses.append("origin = ?")
            params.append(origin)

        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        query = f"SELECT * FROM flights {where_sql} ORDER BY started_at DESC LIMIT ?"
        params.append(limit)

        with self._lock:
            rows = self._conn.execute(query, params).fetchall()
        return [self._row_to_flight(row) for row in rows]

    def get_flight(self, mission_id: str) -> FlightSessionRecord | None:
        """Recupera un vuelo concreto por su mission_id."""
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM flights WHERE mission_id = ?",
                (mission_id,),
            ).fetchone()
        return self._row_to_flight(row) if row is not None else None

    def get_trajectory(
        self,
        mission_id: str,
        max_points: int = 1200,
    ) -> list[FlightTrajectoryPoint]:
        """Devuelve la trayectoria 3D de un vuelo submuestreada preservando anomalías."""
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT * FROM trajectory_points
                WHERE mission_id = ?
                ORDER BY mission_time ASC, id ASC
                """,
                (mission_id,),
            ).fetchall()

        if len(rows) <= max_points:
            selected_rows = rows
        else:
            stride = max(1, len(rows) // max_points)
            selected_rows = [
                row
                for idx, row in enumerate(rows)
                if (idx % stride == 0)
                or (idx == len(rows) - 1)
                or bool(row["is_anomaly"])
            ]

        return [self._row_to_point(row) for row in selected_rows]

    def update_flight_metadata(
        self,
        mission_id: str,
        name: str,
        status: str,
        tags: str,
        notes: str,
    ) -> FlightSessionRecord | None:
        """Actualiza nombre, estado administrativo, etiquetas y notas de un vuelo."""
        with self._lock:
            cursor = self._conn.execute(
                """
                UPDATE flights
                SET name = ?, status = ?, tags = ?, notes = ?
                WHERE mission_id = ?
                """,
                (name, status, tags, notes, mission_id),
            )
            self._conn.commit()
            if cursor.rowcount == 0:
                return None
        return self.get_flight(mission_id)

    def delete_flight(self, mission_id: str) -> bool:
        """Elimina un vuelo y en cascada toda su trayectoria almacenada."""
        with self._lock:
            cursor = self._conn.execute(
                "DELETE FROM flights WHERE mission_id = ?",
                (mission_id,),
            )
            self._conn.commit()
            return cursor.rowcount > 0

    def get_dashboard_counts(self) -> dict[str, int]:
        """Calcula totales rápidos de vuelos, misiones orbitales y anomalías registradas."""
        with self._lock:
            row = self._conn.execute(
                """
                SELECT
                    COUNT(*) AS total_flights,
                    SUM(CASE WHEN status = 'RUNNING' THEN 1 ELSE 0 END) AS running_flights,
                    SUM(CASE WHEN reached_orbit = 1 THEN 1 ELSE 0 END) AS orbital_flights,
                    COALESCE(SUM(anomaly_count), 0) AS total_anomalies,
                    COALESCE(SUM(sample_count), 0) AS total_samples
                FROM flights
                """
            ).fetchone()
        return {
            "total_flights": int(row["total_flights"] or 0),
            "running_flights": int(row["running_flights"] or 0),
            "orbital_flights": int(row["orbital_flights"] or 0),
            "total_anomalies": int(row["total_anomalies"] or 0),
            "total_samples": int(row["total_samples"] or 0),
        }

    def export_flight_json(self, mission_id: str) -> str | None:
        """Serializa metadatos y trayectoria completa de un vuelo en JSON."""
        flight = self.get_flight(mission_id)
        if flight is None:
            return None
        points = self.get_trajectory(mission_id, max_points=10000)
        payload = {
            "flight": flight.model_dump(),
            "trajectory": [point.model_dump() for point in points],
        }
        return json.dumps(payload, indent=2, ensure_ascii=False)

    def export_flight_csv(self, mission_id: str) -> str | None:
        """Serializa la trayectoria de telemetría de un vuelo en formato CSV."""
        flight = self.get_flight(mission_id)
        if flight is None:
            return None
        points = self.get_trajectory(mission_id, max_points=10000)
        buffer = io.StringIO()
        fieldnames = list(FlightTrajectoryPoint.model_fields.keys())
        writer = csv.DictWriter(buffer, fieldnames=fieldnames)
        writer.writeheader()
        for point in points:
            writer.writerow(point.model_dump())
        return buffer.getvalue()

    @staticmethod
    def _row_to_flight(row: sqlite3.Row) -> FlightSessionRecord:
        """Convierte una fila SQLite en FlightSessionRecord validado."""
        return FlightSessionRecord(
            mission_id=row["mission_id"],
            name=row["name"],
            source_mode=row["source_mode"],
            status=row["status"],
            body_name=row["body_name"],
            notes=row["notes"],
            tags=row["tags"],
            started_at=float(row["started_at"]),
            ended_at=float(row["ended_at"]) if row["ended_at"] is not None else None,
            duration_met_s=float(row["duration_met_s"]),
            sample_count=int(row["sample_count"]),
            max_altitude_asl_m=float(row["max_altitude_asl_m"]),
            max_orbital_speed_ms=float(row["max_orbital_speed_ms"]),
            max_dynamic_pressure_pa=float(row["max_dynamic_pressure_pa"]),
            max_thermal_stress_index=float(row["max_thermal_stress_index"]),
            max_g_force=float(row["max_g_force"]),
            min_liquid_fuel_pct=float(row["min_liquid_fuel_pct"]),
            final_specific_orbital_energy=float(row["final_specific_orbital_energy"]),
            reached_orbit=bool(row["reached_orbit"]),
            anomaly_count=int(row["anomaly_count"]),
            min_anomaly_score=(
                float(row["min_anomaly_score"])
                if row["min_anomaly_score"] is not None
                else None
            ),
            origin=row["origin"],
        )

    @staticmethod
    def _row_to_point(row: sqlite3.Row) -> FlightTrajectoryPoint:
        """Convierte una fila SQLite de trayectoria en FlightTrajectoryPoint."""
        return FlightTrajectoryPoint(
            timestamp=float(row["timestamp"]),
            mission_time=float(row["mission_time"]),
            vessel_status=row["vessel_status"],
            body_name=row["body_name"],
            stage=int(row["stage"]),
            position_eci_x=float(row["position_eci_x"]),
            position_eci_y=float(row["position_eci_y"]),
            position_eci_z=float(row["position_eci_z"]),
            velocity_eci_x=float(row["velocity_eci_x"]),
            velocity_eci_y=float(row["velocity_eci_y"]),
            velocity_eci_z=float(row["velocity_eci_z"]),
            latitude=float(row["latitude"]),
            longitude=float(row["longitude"]),
            altitude_asl=float(row["altitude_asl"]),
            orbital_speed=float(row["orbital_speed"]),
            surface_speed=float(row["surface_speed"]),
            vertical_speed=float(row["vertical_speed"]),
            vertical_acceleration=float(row["vertical_acceleration"]),
            pitch=float(row["pitch"]),
            heading=float(row["heading"]),
            roll=float(row["roll"]),
            angle_of_attack=float(row["angle_of_attack"]),
            apoapsis=float(row["apoapsis"]),
            periapsis=float(row["periapsis"]),
            eccentricity=float(row["eccentricity"]),
            inclination=float(row["inclination"]),
            semi_major_axis=float(row["semi_major_axis"]),
            true_anomaly=float(row["true_anomaly"]),
            g_force=float(row["g_force"]),
            dynamic_pressure=float(row["dynamic_pressure"]),
            mach=float(row["mach"]),
            thermal_stress_index=float(row["thermal_stress_index"]),
            cockpit_temp=float(row["cockpit_temp"]),
            cockpit_max_temp=float(row["cockpit_max_temp"]),
            liquid_fuel_pct=float(row["liquid_fuel_pct"]),
            electric_charge_pct=float(row["electric_charge_pct"]),
            twr=float(row["twr"]),
            stage_delta_v=float(row["stage_delta_v"]),
            specific_orbital_energy=float(row["specific_orbital_energy"]),
            anomaly_score=(
                float(row["anomaly_score"])
                if row["anomaly_score"] is not None
                else None
            ),
            is_anomaly=bool(row["is_anomaly"]),
        )
