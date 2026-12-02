"""Router del stream WebSocket en tiempo real y endpoint de salud."""

from __future__ import annotations

from fastapi import APIRouter, Request, WebSocket
from fastapi.responses import JSONResponse

from frontend.controllers.stream_controller import StreamController


def build_stream_router(controller: StreamController) -> APIRouter:
    """Construye el router para telemetría WebSocket y monitoreo de salud."""
    router = APIRouter(tags=["stream"])

    @router.websocket("/ws/telemetry")
    async def telemetry_websocket(websocket: WebSocket) -> None:
        """Canal WebSocket en tiempo real alimentado desde telemetria.procesada."""
        await controller.handle_telemetry_websocket(websocket)

    @router.get("/health")
    def health_check(request: Request) -> JSONResponse:
        """Expone el estado operativo del servicio frontend."""
        return controller.get_health(request)

    return router
