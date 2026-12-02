"""Router de la vista principal de resumen operativo."""

from __future__ import annotations

from fastapi import APIRouter, Request
from fastapi.responses import Response

from frontend.controllers.dashboard_controller import DashboardController


def build_dashboard_router(controller: DashboardController) -> APIRouter:
    """Construye el router del panel de resumen principal."""
    router = APIRouter(tags=["dashboard"])

    @router.get("/")
    def dashboard_page(request: Request) -> Response:
        """Atiende la ruta raíz del centro de control orbital."""
        return controller.render_dashboard(request)

    return router
