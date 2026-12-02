"""Controlador administrativo del histórico de vuelos, replay 3D y exportación."""

from __future__ import annotations

import json
from urllib.parse import quote_plus

from fastapi import Request
from fastapi.responses import RedirectResponse, Response
from fastapi.templating import Jinja2Templates

from frontend.domain.exceptions import (
    DomainValidationError,
    ResourceNotFoundError,
)
from frontend.services.flight_orchestrator import FlightOrchestrator
from frontend.services.history_repository import FlightHistoryRepository
from frontend.services.model_registry_client import ModelRegistryClient
from frontend.validators.history_validator import HistoryAdminValidator


class HistoryController:
    """Gestiona listado filtrado, inspección 3D, edición, borrado y exportación del histórico."""

    def __init__(
        self,
        templates: Jinja2Templates,
        history_repo: FlightHistoryRepository,
        orchestrator: FlightOrchestrator,
        model_client: ModelRegistryClient,
    ) -> None:
        """Inyecta repositorio SQLite, orquestador de vuelos y cliente Databricks."""
        self._templates = templates
        self._history_repo = history_repo
        self._orchestrator = orchestrator
        self._model_client = model_client

    def render_history_list(
        self,
        request: Request,
        search: str = "",
        status: str = "ALL",
        origin: str = "ALL",
        limit: int = 50,
        msg: str = "",
        level: str = "info",
    ) -> Response:
        """Valida filtros y renderiza la consola administrativa del histórico de vuelos."""
        try:
            filters = HistoryAdminValidator.validate_filters(
                search=search,
                status=status,
                origin=origin,
                limit=limit,
            )
        except ValueError as exc:
            raise DomainValidationError(str(exc)) from exc

        flights = self._history_repo.list_flights(
            search=filters.search,
            status=filters.status,
            origin=filters.origin,
            limit=filters.limit,
        )
        counts = self._history_repo.get_dashboard_counts()
        active_mission_id = self._orchestrator.active_mission_id

        context = {
            "request": request,
            "page_title": "Histórico de vuelos",
            "active_nav": "history",
            "csrf_token": getattr(request.state, "csrf_token", ""),
            "flights": flights,
            "filters": filters,
            "counts": counts,
            "active_mission_id": active_mission_id,
            "flash_msg": msg,
            "flash_level": level,
        }
        return self._templates.TemplateResponse(
            request=request,
            name="history_list.html",
            context=context,
        )

    def render_flight_detail(
        self,
        request: Request,
        mission_id: str,
        msg: str = "",
        level: str = "info",
    ) -> Response:
        """Carga un vuelo histórico concreto y su trayectoria 3D para replay interactivo."""
        try:
            valid_id = HistoryAdminValidator.validate_mission_id(mission_id)
        except ValueError as exc:
            raise DomainValidationError(str(exc)) from exc

        flight = self._history_repo.get_flight(valid_id)
        if flight is None:
            raise ResourceNotFoundError(f"No se encontró el vuelo '{valid_id}' en el histórico.")

        trajectory = self._history_repo.get_trajectory(valid_id, max_points=1200)
        is_active = self._orchestrator.active_mission_id == valid_id

        context = {
            "request": request,
            "page_title": f"Vuelo · {flight.name}",
            "active_nav": "history",
            "csrf_token": getattr(request.state, "csrf_token", ""),
            "flight": flight,
            "trajectory_count": len(trajectory),
            "trajectory_json": json.dumps([point.model_dump() for point in trajectory]),
            "is_active": is_active,
            "flash_msg": msg,
            "flash_level": level,
        }
        return self._templates.TemplateResponse(
            request=request,
            name="history_detail.html",
            context=context,
        )

    def update_flight(
        self,
        mission_id: str,
        name: str,
        status: str,
        tags: str,
        notes: str,
    ) -> RedirectResponse:
        """Valida y aplica cambios administrativos sobre nombre, estado, etiquetas y notas."""
        try:
            valid_id = HistoryAdminValidator.validate_mission_id(mission_id)
            command = HistoryAdminValidator.validate_update(
                name=name,
                status=status,
                tags=tags,
                notes=notes,
            )
        except ValueError as exc:
            raise DomainValidationError(str(exc)) from exc

        updated = self._history_repo.update_flight_metadata(
            mission_id=valid_id,
            name=command.name,
            status=command.status,
            tags=command.tags,
            notes=command.notes,
        )
        if updated is None:
            raise ResourceNotFoundError(f"No se encontró el vuelo '{valid_id}'.")

        message = quote_plus(f"Metadatos del vuelo '{updated.name}' actualizados.")
        return RedirectResponse(
            url=f"/history/{valid_id}?msg={message}&level=success",
            status_code=303,
        )

    def delete_flight(self, mission_id: str) -> RedirectResponse:
        """Elimina un vuelo histórico impidiendo borrar una sesión actualmente en ejecución."""
        try:
            valid_id = HistoryAdminValidator.validate_mission_id(mission_id)
        except ValueError as exc:
            raise DomainValidationError(str(exc)) from exc

        if self._orchestrator.active_mission_id == valid_id:
            raise DomainValidationError(
                "No se puede eliminar un vuelo mientras está en ejecución. Detén primero el vuelo."
            )

        deleted = self._history_repo.delete_flight(valid_id)
        if not deleted:
            raise ResourceNotFoundError(f"No se encontró el vuelo '{valid_id}'.")

        message = quote_plus(f"Vuelo '{valid_id}' eliminado del histórico local.")
        return RedirectResponse(
            url=f"/history?msg={message}&level=info",
            status_code=303,
        )

    def export_flight(self, mission_id: str, fmt: str = "json") -> Response:
        """Exporta el vuelo histórico y su trayectoria 3D como descarga JSON o CSV."""
        try:
            valid_id = HistoryAdminValidator.validate_mission_id(mission_id)
            valid_fmt = HistoryAdminValidator.validate_export_format(fmt)
        except ValueError as exc:
            raise DomainValidationError(str(exc)) from exc

        if valid_fmt == "json":
            payload = self._history_repo.export_flight_json(valid_id)
            media_type = "application/json; charset=utf-8"
            filename = f"{valid_id}.json"
        else:
            payload = self._history_repo.export_flight_csv(valid_id)
            media_type = "text/csv; charset=utf-8"
            filename = f"{valid_id}.csv"

        if payload is None:
            raise ResourceNotFoundError(f"No se encontró el vuelo '{valid_id}'.")

        return Response(
            content=payload,
            media_type=media_type,
            headers={"Content-Disposition": f'attachment; filename="{filename}"'},
        )

    def sync_databricks_history(self) -> RedirectResponse:
        """Sincroniza resúmenes históricos desde Databricks gold_mission_summary si está disponible."""
        remote_records = self._model_client.fetch_remote_mission_summaries(limit=30)
        for record in remote_records:
            self._history_repo.upsert_external_flight(record)

        if remote_records:
            message = quote_plus(
                f"Sincronizados {len(remote_records)} vuelos desde Databricks Gold."
            )
            level = "success"
        else:
            message = quote_plus(
                "No se obtuvieron vuelos remotos (configura DATABRICKS_HOST, DATABRICKS_TOKEN y DATABRICKS_WAREHOUSE_ID)."
            )
            level = "warning"
        return RedirectResponse(
            url=f"/history?msg={message}&level={level}",
            status_code=303,
        )
