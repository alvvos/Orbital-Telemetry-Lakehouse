"""Router administrativo del histórico de vuelos, replay 3D y exportación."""

from __future__ import annotations

from fastapi import APIRouter, Form, Query, Request
from fastapi.responses import RedirectResponse, Response

from frontend.controllers.history_controller import HistoryController


def build_history_router(controller: HistoryController) -> APIRouter:
    """Construye el router de administración CRUD y reproducción 3D de vuelos históricos."""
    router = APIRouter(prefix="/history", tags=["history"])

    @router.get("")
    def history_list_page(
        request: Request,
        search: str = Query(default=""),
        status: str = Query(default="ALL"),
        origin: str = Query(default="ALL"),
        limit: int = Query(default=50),
        msg: str = Query(default=""),
        level: str = Query(default="info"),
    ) -> Response:
        """Renderiza el catálogo filtrable del histórico de vuelos."""
        return controller.render_history_list(
            request=request,
            search=search,
            status=status,
            origin=origin,
            limit=limit,
            msg=msg,
            level=level,
        )

    @router.post("/sync-databricks")
    def sync_databricks_action() -> RedirectResponse:
        """Sincroniza misiones desde Databricks gold_mission_summary."""
        return controller.sync_databricks_history()

    @router.get("/{mission_id}")
    def history_detail_page(
        request: Request,
        mission_id: str,
        msg: str = Query(default=""),
        level: str = Query(default="info"),
    ) -> Response:
        """Renderiza la página de replay 3D y edición de metadatos de un vuelo."""
        return controller.render_flight_detail(
            request=request,
            mission_id=mission_id,
            msg=msg,
            level=level,
        )

    @router.post("/{mission_id}/update")
    def update_flight_action(
        mission_id: str,
        name: str = Form(...),
        status: str = Form("COMPLETED"),
        tags: str = Form(""),
        notes: str = Form(""),
    ) -> RedirectResponse:
        """Actualiza los metadatos administrativos de un vuelo concreto."""
        return controller.update_flight(
            mission_id=mission_id,
            name=name,
            status=status,
            tags=tags,
            notes=notes,
        )

    @router.post("/{mission_id}/delete")
    def delete_flight_action(mission_id: str) -> RedirectResponse:
        """Elimina un vuelo histórico del repositorio local."""
        return controller.delete_flight(mission_id=mission_id)

    @router.get("/{mission_id}/export")
    def export_flight_action(
        mission_id: str,
        fmt: str = Query(default="json"),
    ) -> Response:
        """Descarga los datos de un vuelo histórico en JSON o CSV."""
        return controller.export_flight(mission_id=mission_id, fmt=fmt)

    return router
