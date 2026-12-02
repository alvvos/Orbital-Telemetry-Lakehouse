"""Controlador de la vista principal de resumen operativo."""

from __future__ import annotations

from fastapi import Request
from fastapi.responses import Response
from fastapi.templating import Jinja2Templates

from frontend.services.flight_orchestrator import FlightOrchestrator
from frontend.services.history_repository import FlightHistoryRepository
from frontend.services.kafka_consumer import LiveTelemetryHub
from frontend.services.model_registry_client import ModelRegistryClient


class DashboardController:
    """Construye la página principal consolidando telemetría, histórico y Model Registry."""

    def __init__(
        self,
        templates: Jinja2Templates,
        history_repo: FlightHistoryRepository,
        orchestrator: FlightOrchestrator,
        telemetry_hub: LiveTelemetryHub,
        model_client: ModelRegistryClient,
    ) -> None:
        """Inyecta dependencias de servicios y motor de plantillas SSR."""
        self._templates = templates
        self._history_repo = history_repo
        self._orchestrator = orchestrator
        self._telemetry_hub = telemetry_hub
        self._model_client = model_client

    def render_dashboard(self, request: Request) -> Response:
        """Renderiza la vista general de control de misión."""
        counts = self._history_repo.get_dashboard_counts()
        recent_flights = self._history_repo.list_flights(limit=6)
        control_status = self._orchestrator.get_control_status()
        live_snapshot = self._telemetry_hub.get_snapshot()
        model_snapshot = self._model_client.get_snapshot(force_refresh=False)

        context = {
            "request": request,
            "page_title": "Centro de control",
            "active_nav": "dashboard",
            "csrf_token": getattr(request.state, "csrf_token", ""),
            "counts": counts,
            "recent_flights": recent_flights,
            "control_status": control_status,
            "live_snapshot": live_snapshot,
            "model_snapshot": model_snapshot,
        }
        return self._templates.TemplateResponse(
            request=request,
            name="dashboard.html",
            context=context,
        )
