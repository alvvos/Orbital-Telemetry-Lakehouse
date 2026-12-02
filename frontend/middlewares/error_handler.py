"""Gestión centralizada de excepciones de dominio y HTTP con respuesta SSR o JSON."""

from __future__ import annotations

import logging
from typing import Any

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response
from fastapi.templating import Jinja2Templates
from starlette.exceptions import HTTPException as StarletteHTTPException

from frontend.domain.exceptions import DomainValidationError, ResourceNotFoundError

logger = logging.getLogger("frontend.errors")


def _wants_json(request: Request) -> bool:
    """Determina si el cliente espera respuesta JSON en lugar de página HTML SSR."""
    accept = request.headers.get("accept", "").lower()
    return (
        request.url.path.startswith("/api/")
        or ("application/json" in accept and "text/html" not in accept)
    )


def register_error_handlers(app: FastAPI, templates: Jinja2Templates) -> None:
    """Registra manejadores globales para errores de validación, 404 y fallos internos."""

    def render_error(
        request: Request,
        status_code: int,
        title: str,
        message: str,
    ) -> Response:
        """Construye respuesta JSON o plantilla SSR de error con trazabilidad request_id."""
        request_id = getattr(request.state, "request_id", "-")
        if _wants_json(request):
            return JSONResponse(
                status_code=status_code,
                content={
                    "error": title,
                    "detail": message,
                    "request_id": request_id,
                },
            )
        context: dict[str, Any] = {
            "request": request,
            "page_title": f"Error {status_code}",
            "active_nav": "",
            "status_code": status_code,
            "error_title": title,
            "error_message": message,
            "request_id": request_id,
            "csrf_token": getattr(request.state, "csrf_token", ""),
        }
        return templates.TemplateResponse(
            request=request,
            name="error.html",
            context=context,
            status_code=status_code,
        )

    @app.exception_handler(DomainValidationError)
    async def handle_validation_error(
        request: Request,
        exc: DomainValidationError,
    ) -> Response:
        """Responde con HTTP 400 ante parámetros o contratos inválidos."""
        return render_error(request, 400, "Validación rechazada", str(exc))

    @app.exception_handler(ResourceNotFoundError)
    async def handle_not_found_error(
        request: Request,
        exc: ResourceNotFoundError,
    ) -> Response:
        """Responde con HTTP 404 cuando no se encuentra el recurso solicitado."""
        return render_error(request, 404, "Recurso no encontrado", str(exc))

    @app.exception_handler(StarletteHTTPException)
    async def handle_http_exception(
        request: Request,
        exc: StarletteHTTPException,
    ) -> Response:
        """Uniforma excepciones HTTP estándar en el formato del portal MPA."""
        return render_error(
            request,
            exc.status_code,
            f"Error HTTP {exc.status_code}",
            str(exc.detail),
        )

    @app.exception_handler(Exception)
    async def handle_unexpected_error(
        request: Request,
        exc: Exception,
    ) -> Response:
        """Captura errores no controlados sin filtrar trazas internas al navegador."""
        request_id = getattr(request.state, "request_id", "-")
        logger.exception("Error interno no controlado (request_id=%s): %s", request_id, exc)
        return render_error(
            request,
            500,
            "Error interno del servidor",
            "Se produjo un fallo inesperado procesando la solicitud.",
        )
