"""Controlador del Unity Catalog Model Registry y resultados de experimentos MLflow."""

from __future__ import annotations

from urllib.parse import quote_plus

from fastapi import Request
from fastapi.responses import RedirectResponse, Response
from fastapi.templating import Jinja2Templates

from frontend.domain.exceptions import (
    DomainValidationError,
    ResourceNotFoundError,
)
from frontend.services.history_repository import FlightHistoryRepository
from frontend.services.model_registry_client import ModelRegistryClient
from frontend.validators.model_validator import ModelRegistryValidator


class ModelRegistryController:
    """Presenta versiones del modelo registrado, runs MLflow y evaluación de anomalías."""

    def __init__(
        self,
        templates: Jinja2Templates,
        model_client: ModelRegistryClient,
        history_repo: FlightHistoryRepository,
    ) -> None:
        """Inyecta cliente de Model Registry, repositorio local y motor de plantillas."""
        self._templates = templates
        self._model_client = model_client
        self._history_repo = history_repo

    def render_models_page(
        self,
        request: Request,
        threshold: str = "0.0",
        mission_id: str = "",
        selected_version: str | None = None,
        msg: str = "",
        level: str = "info",
    ) -> Response:
        """Renderiza versiones UC, métricas MLflow y tabla interactiva de predicciones."""
        try:
            filters = ModelRegistryValidator.validate_filter_params(
                threshold=threshold,
                mission_id=mission_id,
            )
            valid_version = (
                ModelRegistryValidator.validate_version(selected_version)
                if selected_version is not None
                else None
            )
        except ValueError as exc:
            raise DomainValidationError(str(exc)) from exc

        snapshot = self._model_client.get_snapshot(force_refresh=False)
        highlighted_version = None
        if valid_version is not None:
            highlighted_version = next(
                (ver for ver in snapshot.versions if ver.version == valid_version),
                None,
            )
            if highlighted_version is None:
                raise ResourceNotFoundError(
                    f"La versión '{valid_version}' no existe en {snapshot.registered_model_name}."
                )

        predictions = snapshot.recent_predictions
        if filters.mission_id:
            predictions = [
                item for item in predictions if item.mission_id == filters.mission_id
            ]

        evaluated_predictions = [
            {
                "mission_id": item.mission_id,
                "window_index": item.window_index,
                "window_start_met": item.window_start_met,
                "window_end_met": item.window_end_met,
                "dominant_vessel_status": item.dominant_vessel_status,
                "anomaly_score": item.anomaly_score,
                "is_anomaly_at_threshold": item.anomaly_score < filters.threshold,
                "mlflow_run_id": item.mlflow_run_id or "-",
                "gold_delta_version": item.gold_delta_version,
            }
            for item in predictions
        ]
        flagged_count = sum(
            1 for item in evaluated_predictions if item["is_anomaly_at_threshold"]
        )
        local_flights = self._history_repo.list_flights(limit=15)

        context = {
            "request": request,
            "page_title": "Model Registry y MLflow",
            "active_nav": "models",
            "csrf_token": getattr(request.state, "csrf_token", ""),
            "snapshot": snapshot,
            "filters": filters,
            "highlighted_version": highlighted_version,
            "evaluated_predictions": evaluated_predictions,
            "flagged_count": flagged_count,
            "local_flights": local_flights,
            "flash_msg": msg,
            "flash_level": level,
        }
        return self._templates.TemplateResponse(
            request=request,
            name="model_registry.html",
            context=context,
        )

    def refresh_registry(self) -> RedirectResponse:
        """Fuerza la actualización inmediata contra Databricks UC Model Registry y MLflow."""
        snapshot = self._model_client.get_snapshot(force_refresh=True)
        if snapshot.connected:
            message = quote_plus(
                f"Model Registry actualizado ({len(snapshot.versions)} versiones, {len(snapshot.recent_runs)} runs MLflow)."
            )
            level = "success"
        else:
            message = quote_plus(
                snapshot.error_message or "Databricks no disponible; operando en modo degradado."
            )
            level = "warning"
        return RedirectResponse(
            url=f"/models?msg={message}&level={level}",
            status_code=303,
        )
