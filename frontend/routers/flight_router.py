"""Router para telemetría 3D en vivo y control de arranque/parada de vuelos."""

from __future__ import annotations

from fastapi import APIRouter, Form, Query, Request
from fastapi.responses import RedirectResponse, Response

from frontend.controllers.flight_controller import FlightController


def build_flight_router(controller: FlightController) -> APIRouter:
    """Construye el router de cabina en vivo y gestión del ciclo de vida de vuelos."""
    router = APIRouter(prefix="/flights", tags=["flights"])

    @router.get("/live")
    def live_flight_page(
        request: Request,
        msg: str = Query(default=""),
        level: str = Query(default="info"),
    ) -> Response:
        """Renderiza la página de telemetría 3D en tiempo real."""
        return controller.render_live_flight(request=request, msg=msg, level=level)

    @router.post("/start")
    def start_flight_action(
        name: str = Form(...),
        source_mode: str = Form("SIMULATED_ASCENT"),
        frequency_hz: str = Form("10"),
        inclination_deg: str = Form("28.5"),
        target_altitude_km: str = Form("100"),
        notes: str = Form(""),
    ) -> RedirectResponse:
        """Procesa el formulario MPA para iniciar un nuevo vuelo."""
        return controller.start_flight(
            name=name,
            source_mode=source_mode,
            frequency_hz=frequency_hz,
            inclination_deg=inclination_deg,
            target_altitude_km=target_altitude_km,
            notes=notes,
        )

    @router.post("/stop")
    def stop_flight_action(
        final_status: str = Form("STOPPED"),
        notes: str = Form(""),
    ) -> RedirectResponse:
        """Procesa el formulario MPA para detener el vuelo activo."""
        return controller.stop_flight(final_status=final_status, notes=notes)

    return router
