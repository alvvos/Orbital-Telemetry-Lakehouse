"""Controlador de vuelos en vivo, arranque/parada y telemetría 3D en tiempo real."""

from __future__ import annotations

import json
from urllib.parse import quote_plus

from fastapi import Request
from fastapi.responses import RedirectResponse, Response
from fastapi.templating import Jinja2Templates

from frontend.domain.exceptions import DomainValidationError
from frontend.services.flight_orchestrator import FlightOrchestrator
from frontend.services.kafka_consumer import LiveTelemetryHub
from frontend.services.model_registry_client import ModelRegistryClient
from frontend.validators.flight_validator import FlightControlValidator


class FlightController:
    """Orquesta vistas y comandos POST para iniciar, supervisar en 3D y detener vuelos."""

    def __init__(
        self,
        templates: Jinja2Templates,
        orchestrator: FlightOrchestrator,
        telemetry_hub: LiveTelemetryHub,
        model_client: ModelRegistryClient,
    ) -> None:
        """Recibe los servicios de control de vuelo, telemetría en vivo y Model Registry."""
        self._templates = templates
        self._orchestrator = orchestrator
        self._telemetry_hub = telemetry_hub
        self._model_client = model_client

    def render_live_flight(
        self,
        request: Request,
        msg: str = "",
        level: str = "info",
    ) -> Response:
        """Renderiza la cabina 3D en tiempo real junto con formularios de control de vuelo."""
        control_status = self._orchestrator.get_control_status()
        live_snapshot = self._telemetry_hub.get_snapshot()
        model_snapshot = self._model_client.get_snapshot(force_refresh=False)

        context = {
            "request": request,
            "page_title": "Vuelo en vivo 3D",
            "active_nav": "live",
            "csrf_token": getattr(request.state, "csrf_token", ""),
            "control_status": control_status,
            "live_snapshot": live_snapshot,
            "initial_trail_json": json.dumps(live_snapshot["trail"]),
            "initial_latest_json": json.dumps(live_snapshot["latest_point"]),
            "initial_assessment_json": json.dumps(live_snapshot["latest_assessment"]),
            "model_snapshot": model_snapshot,
            "flash_msg": msg,
            "flash_level": level,
        }
        return self._templates.TemplateResponse(
            request=request,
            name="live_flight.html",
            context=context,
        )

    def start_flight(
        self,
        name: str,
        source_mode: str,
        frequency_hz: str,
        inclination_deg: str,
        target_altitude_km: str,
        notes: str,
    ) -> RedirectResponse:
        """Valida los parámetros de misión, arranca el vuelo y redirige a la vista 3D."""
        try:
            command = FlightControlValidator.validate_start(
                name=name,
                source_mode=source_mode,
                frequency_hz=frequency_hz,
                inclination_deg=inclination_deg,
                target_altitude_km=target_altitude_km,
                notes=notes,
            )
        except ValueError as exc:
            raise DomainValidationError(str(exc)) from exc

        record = self._orchestrator.start_flight(command)
        message = quote_plus(
            f"Vuelo '{record.name}' ({record.mission_id}) iniciado en modo {record.source_mode}."
        )
        return RedirectResponse(
            url=f"/flights/live?msg={message}&level=success",
            status_code=303,
        )

    def stop_flight(
        self,
        final_status: str,
        notes: str,
    ) -> RedirectResponse:
        """Valida los datos de cierre, detiene el vuelo activo y redirige al resultado."""
        try:
            command = FlightControlValidator.validate_stop(
                final_status=final_status,
                notes=notes,
            )
        except ValueError as exc:
            raise DomainValidationError(str(exc)) from exc

        stopped = self._orchestrator.stop_active_flight(command)
        if stopped is None:
            message = quote_plus("No había ningún vuelo activo en ejecución.")
            return RedirectResponse(
                url=f"/flights/live?msg={message}&level=warning",
                status_code=303,
            )

        message = quote_plus(
            f"Vuelo '{stopped.name}' ({stopped.mission_id}) detenido con estado {stopped.status}."
        )
        return RedirectResponse(
            url=f"/flights/live?msg={message}&level=info",
            status_code=303,
        )
