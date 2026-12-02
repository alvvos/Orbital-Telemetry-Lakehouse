"""Cliente tolerante a fallos para Unity Catalog Model Registry, MLflow y evaluación en vivo."""

from __future__ import annotations

import logging
import math
import threading
import time
from typing import Any

import httpx

from frontend.config import FrontendConfig
from frontend.domain.contracts import ProcessedTelemetryEvent
from frontend.domain.models import (
    DatabricksMissionPrediction,
    FlightSessionRecord,
    LiveAnomalyAssessment,
    MlflowRunSummary,
    ModelRegistrySnapshot,
    ModelVersionSummary,
)

logger = logging.getLogger(__name__)

KERBIN_MU: float = 3.5316e12
CACHE_TTL_SECONDS: float = 30.0


class ModelRegistryClient:
    """Consulta versiones UC/MLflow y resultados Delta con degradación controlada offline."""

    def __init__(
        self,
        config: FrontendConfig,
        http_client: httpx.Client | None = None,
    ) -> None:
        """Inicializa el cliente con caché temporal y estado seguro para operación offline."""
        self._config = config
        self._http_client = http_client
        self._lock = threading.RLock()
        self._cached_snapshot: ModelRegistrySnapshot | None = None
        self._cached_at: float = 0.0

    def get_snapshot(self, force_refresh: bool = False) -> ModelRegistrySnapshot:
        """Obtiene el estado del Model Registry usando caché corta o refresco explícito."""
        with self._lock:
            now = time.time()
            if (
                not force_refresh
                and self._cached_snapshot is not None
                and (now - self._cached_at) < CACHE_TTL_SECONDS
            ):
                return self._cached_snapshot

        snapshot = self._fetch_remote_snapshot()
        with self._lock:
            self._cached_snapshot = snapshot
            self._cached_at = time.time()
        return snapshot

    def fetch_remote_mission_summaries(self, limit: int = 30) -> list[FlightSessionRecord]:
        """Consulta resúmenes históricos desde gold_mission_summary si hay SQL Warehouse configurado."""
        if not (
            self._config.is_databricks_configured and self._config.databricks_warehouse_id
        ):
            return []

        statement = (
            f"SELECT mission_id, body_name, CAST(UNIX_TIMESTAMP(mission_start_ts) AS DOUBLE), "
            f"CAST(UNIX_TIMESTAMP(mission_end_ts) AS DOUBLE), duration_met_s, total_samples, "
            f"max_altitude_asl_m, max_dynamic_pressure_pa, max_thermal_stress_index, "
            f"max_g_force, min_liquid_fuel_pct, final_specific_orbital_energy, reached_orbit "
            f"FROM {self._config.gold_summary_table} "
            f"ORDER BY mission_start_ts DESC LIMIT {int(limit)}"
        )
        rows = self._execute_sql_statement(statement)
        records: list[FlightSessionRecord] = []
        for row in rows:
            if len(row) < 13 or not row[0]:
                continue
            mission_id = str(row[0])
            records.append(
                FlightSessionRecord(
                    mission_id=mission_id,
                    name=f"Delta Gold · {mission_id}",
                    source_mode="KAFKA_OBSERVE",
                    status="COMPLETED",
                    body_name=str(row[1] or "Kerbin"),
                    notes="Sincronizado desde Databricks gold_mission_summary.",
                    tags="databricks, gold",
                    started_at=self._to_float(row[2], time.time()),
                    ended_at=self._to_float(row[3], time.time()),
                    duration_met_s=self._to_float(row[4], 0.0),
                    sample_count=int(self._to_float(row[5], 0.0)),
                    max_altitude_asl_m=self._to_float(row[6], 0.0),
                    max_dynamic_pressure_pa=self._to_float(row[7], 0.0),
                    max_thermal_stress_index=self._to_float(row[8], 0.0),
                    max_g_force=self._to_float(row[9], 0.0),
                    min_liquid_fuel_pct=self._to_float(row[10], 100.0),
                    final_specific_orbital_energy=self._to_float(row[11], 0.0),
                    reached_orbit=str(row[12]).lower() in {"true", "1"},
                    origin="DATABRICKS",
                )
            )
        return records

    def evaluate_live_point(self, event: ProcessedTelemetryEvent) -> LiveAnomalyAssessment:
        """Evalúa anomalías en tiempo real calibrando el umbral con el modelo registrado."""
        snapshot = self._cached_snapshot
        baseline_p50 = 0.12
        threshold = 0.0
        model_source = "Envolvente física local (modo offline)"

        if snapshot is not None and snapshot.connected:
            version_tag = (
                f"v{snapshot.versions[0].version}" if snapshot.versions else "UC"
            )
            model_source = f"{snapshot.registered_model_name} ({version_tag})"
            if snapshot.latest_run and "test_score_p50" in snapshot.latest_run.metrics:
                baseline_p50 = max(
                    0.04, float(snapshot.latest_run.metrics["test_score_p50"])
                )

        penalty = 0.0
        reasons: list[str] = []

        if event.analytics.thermal_stress_index > 0.65:
            excess = event.analytics.thermal_stress_index - 0.65
            penalty += 0.25 + excess * 0.8
            reasons.append(
                f"Estrés térmico elevado ({event.analytics.thermal_stress_index:.3f})"
            )

        if abs(event.engineering.g_force) > 5.5:
            penalty += 0.16 + (abs(event.engineering.g_force) - 5.5) * 0.05
            reasons.append(f"Carga estructural alta ({event.engineering.g_force:.2f} G)")

        if event.engineering.dynamic_pressure > 48000.0:
            penalty += 0.15 + (event.engineering.dynamic_pressure - 48000.0) / 100000.0
            reasons.append(
                f"Presión dinámica Q extrema ({event.engineering.dynamic_pressure / 1000.0:.1f} kPa)"
            )

        if abs(event.attitude.angle_of_attack) > 12.0 and event.engineering.dynamic_pressure > 5000.0:
            penalty += 0.14 + (abs(event.attitude.angle_of_attack) - 12.0) * 0.01
            reasons.append(
                f"Ángulo de ataque inestable ({event.attitude.angle_of_attack:.1f}°)"
            )

        if abs(event.analytics.vertical_acceleration) > 120.0:
            penalty += 0.18
            reasons.append(
                f"Pico de aceleración vertical ({event.analytics.vertical_acceleration:.1f} m/s²)"
            )

        px, py, pz = event.kinematics.position_eci
        vx, vy, vz = event.kinematics.velocity_eci
        radius = math.sqrt(px * px + py * py + pz * pz)
        speed_sq = vx * vx + vy * vy + vz * vz
        if radius > 0.0 and event.orbital.body_name == "Kerbin":
            recomputed = 0.5 * speed_sq - (KERBIN_MU / radius)
            residual = abs(event.analytics.specific_orbital_energy - recomputed)
            if residual > 50000.0:
                penalty += 0.18
                reasons.append(f"Residuo Vis-Viva anómalo ({residual / 1e3:.1f} kJ/kg)")

        score = round(baseline_p50 - penalty, 5)
        is_anomaly = score < threshold
        if is_anomaly:
            severity = "ANOMALY"
        elif score < baseline_p50 * 0.45:
            severity = "WARNING"
        else:
            severity = "NOMINAL"

        return LiveAnomalyAssessment(
            score=score,
            is_anomaly=is_anomaly,
            threshold=threshold,
            severity=severity,
            model_source=model_source,
            reasons=reasons,
        )

    def _fetch_remote_snapshot(self) -> ModelRegistrySnapshot:
        """Consulta Unity Catalog Model Registry, MLflow y opcionalmente predicciones Gold."""
        now = time.time()
        if not self._config.is_databricks_configured:
            return ModelRegistrySnapshot(
                connected=False,
                mode_label="Modo degradado offline (sin credenciales Databricks)",
                registered_model_name=self._config.registered_model_full_name,
                experiment_name=self._config.databricks_mlflow_experiment,
                error_message=(
                    "Define DATABRICKS_HOST y DATABRICKS_TOKEN en .env para consultar "
                    "Unity Catalog Model Registry y MLflow."
                ),
                fetched_at=now,
            )

        headers = {
            "Authorization": f"Bearer {self._config.databricks_token}",
            "Content-Type": "application/json",
        }
        client = self._http_client or httpx.Client(
            base_url=self._config.databricks_host,
            headers=headers,
            timeout=6.0,
        )
        should_close = self._http_client is None
        errors: list[str] = []
        versions: list[ModelVersionSummary] = []
        recent_runs: list[MlflowRunSummary] = []
        predictions: list[DatabricksMissionPrediction] = []

        try:
            versions, ver_err = self._fetch_uc_versions(client)
            if ver_err:
                errors.append(ver_err)

            recent_runs, run_err = self._fetch_mlflow_runs(client)
            if run_err:
                errors.append(run_err)

            if self._config.databricks_warehouse_id:
                predictions = self._fetch_gold_predictions()
        except Exception as exc:
            logger.warning("Error consultando Databricks Model Registry: %s", exc)
            errors.append(str(exc))
        finally:
            if should_close:
                client.close()

        connected = bool(versions or recent_runs or not errors)
        mode_label = (
            "Conectado a Databricks Unity Catalog + MLflow"
            if connected
            else "Databricks temporalmente no disponible (degradación controlada)"
        )

        return ModelRegistrySnapshot(
            connected=connected,
            mode_label=mode_label,
            registered_model_name=self._config.registered_model_full_name,
            experiment_name=self._config.databricks_mlflow_experiment,
            versions=versions,
            latest_run=recent_runs[0] if recent_runs else None,
            recent_runs=recent_runs,
            recent_predictions=predictions,
            error_message="; ".join(errors) if errors else None,
            fetched_at=now,
        )

    def _fetch_uc_versions(
        self,
        client: httpx.Client,
    ) -> tuple[list[ModelVersionSummary], str | None]:
        """Recupera las versiones registradas del modelo en Unity Catalog."""
        full_name = self._config.registered_model_full_name
        alias_by_version: dict[str, list[str]] = {}

        model_resp = client.get(f"/api/2.1/unity-catalog/models/{full_name}")
        if model_resp.status_code == 200:
            model_data = model_resp.json()
            for alias_entry in model_data.get("aliases") or []:
                ver_num = str(alias_entry.get("version_num", ""))
                alias_name = str(alias_entry.get("alias_name", ""))
                if ver_num and alias_name:
                    alias_by_version.setdefault(ver_num, []).append(alias_name)

        versions_resp = client.get(
            f"/api/2.1/unity-catalog/models/{full_name}/versions",
            params={"max_results": 20},
        )
        if versions_resp.status_code != 200:
            return (
                [],
                f"UC Model Registry respondió HTTP {versions_resp.status_code} para {full_name}",
            )

        payload = versions_resp.json()
        raw_versions = payload.get("model_versions") or []
        results: list[ModelVersionSummary] = []
        for item in raw_versions:
            ver_str = str(item.get("version", ""))
            results.append(
                ModelVersionSummary(
                    version=ver_str,
                    status=str(item.get("status", "READY")),
                    run_id=item.get("run_id"),
                    source=item.get("source"),
                    creation_timestamp=item.get("created_at") or item.get("creation_timestamp"),
                    last_updated_timestamp=item.get("updated_at")
                    or item.get("last_updated_timestamp"),
                    aliases=alias_by_version.get(ver_str, []),
                    description=str(item.get("comment") or item.get("description") or ""),
                )
            )
        results.sort(
            key=lambda item: int(item.version) if item.version.isdigit() else 0,
            reverse=True,
        )
        return results, None

    def _fetch_mlflow_runs(
        self,
        client: httpx.Client,
    ) -> tuple[list[MlflowRunSummary], str | None]:
        """Consulta las ejecuciones recientes del experimento MLflow configurado."""
        exp_resp = client.get(
            "/api/2.0/mlflow/experiments/get-by-name",
            params={"experiment_name": self._config.databricks_mlflow_experiment},
        )
        if exp_resp.status_code != 200:
            return (
                [],
                f"Experimento MLflow no accesible (HTTP {exp_resp.status_code})",
            )

        experiment = exp_resp.json().get("experiment") or {}
        experiment_id = experiment.get("experiment_id")
        if not experiment_id:
            return [], "Experimento MLflow sin experiment_id."

        runs_resp = client.post(
            "/api/2.0/mlflow/runs/search",
            json={
                "experiment_ids": [str(experiment_id)],
                "max_results": 10,
                "order_by": ["attributes.start_time DESC"],
            },
        )
        if runs_resp.status_code != 200:
            return (
                [],
                f"Búsqueda de runs MLflow falló (HTTP {runs_resp.status_code})",
            )

        runs: list[MlflowRunSummary] = []
        for item in runs_resp.json().get("runs") or []:
            info = item.get("info") or {}
            data = item.get("data") or {}
            params = {
                str(p["key"]): p.get("value")
                for p in (data.get("params") or [])
                if "key" in p
            }
            metrics = {
                str(m["key"]): float(m["value"])
                for m in (data.get("metrics") or [])
                if "key" in m and m.get("value") is not None
            }
            runs.append(
                MlflowRunSummary(
                    run_id=str(info.get("run_id", "")),
                    run_name=str(info.get("run_name") or "isolation_forest_run"),
                    status=str(info.get("status") or "FINISHED"),
                    start_time=info.get("start_time"),
                    end_time=info.get("end_time"),
                    params=params,
                    metrics=metrics,
                )
            )
        return runs, None

    def _fetch_gold_predictions(self, limit: int = 100) -> list[DatabricksMissionPrediction]:
        """Recupera las ventanas evaluadas recientes desde gold_anomaly_predictions vía SQL API."""
        statement = (
            f"SELECT mission_id, window_index, window_start_met, window_end_met, "
            f"dominant_vessel_status, anomaly_score, is_anomaly, mlflow_run_id, gold_delta_version "
            f"FROM {self._config.gold_predictions_table} "
            f"ORDER BY anomaly_score ASC LIMIT {int(limit)}"
        )
        rows = self._execute_sql_statement(statement)
        predictions: list[DatabricksMissionPrediction] = []
        for row in rows:
            if len(row) < 9 or not row[0]:
                continue
            predictions.append(
                DatabricksMissionPrediction(
                    mission_id=str(row[0]),
                    window_index=int(self._to_float(row[1], 0.0)),
                    window_start_met=self._to_float(row[2], 0.0),
                    window_end_met=self._to_float(row[3], 0.0),
                    dominant_vessel_status=str(row[4] or "UNKNOWN"),
                    anomaly_score=self._to_float(row[5], 0.0),
                    is_anomaly=str(row[6]).lower() in {"true", "1"},
                    mlflow_run_id=str(row[7]) if row[7] else None,
                    gold_delta_version=(
                        int(self._to_float(row[8], -1.0)) if row[8] is not None else None
                    ),
                )
            )
        return predictions

    def _execute_sql_statement(self, statement: str) -> list[list[Any]]:
        """Ejecuta una consulta de solo lectura en Databricks Serverless SQL Warehouse."""
        if not (
            self._config.is_databricks_configured and self._config.databricks_warehouse_id
        ):
            return []
        headers = {
            "Authorization": f"Bearer {self._config.databricks_token}",
            "Content-Type": "application/json",
        }
        client = self._http_client or httpx.Client(
            base_url=self._config.databricks_host,
            headers=headers,
            timeout=15.0,
        )
        should_close = self._http_client is None
        try:
            response = client.post(
                "/api/2.0/sql/statements",
                json={
                    "warehouse_id": self._config.databricks_warehouse_id,
                    "statement": statement,
                    "wait_timeout": "10s",
                },
            )
            if response.status_code != 200:
                return []
            payload = response.json()
            result = payload.get("result") or {}
            return list(result.get("data_array") or [])
        except Exception as exc:
            logger.debug("Consulta Databricks SQL omitida por degradación controlada: %s", exc)
            return []
        finally:
            if should_close:
                client.close()

    @staticmethod
    def _to_float(value: Any, default: float) -> float:
        """Convierte de forma segura valores devueltos por SQL Statement API a float."""
        try:
            return float(value) if value is not None else default
        except (TypeError, ValueError):
            return default
