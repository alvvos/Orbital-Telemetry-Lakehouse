"""Middleware de logging estructurado con medición de latencia por petición HTTP."""

from __future__ import annotations

import logging
import time
from typing import Awaitable, Callable

from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import Response

logger = logging.getLogger("frontend.access")


class StructuredLoggingMiddleware(BaseHTTPMiddleware):
    """Registra método, ruta, código de estado y tiempo de respuesta en milisegundos."""

    async def dispatch(
        self,
        request: Request,
        call_next: Callable[[Request], Awaitable[Response]],
    ) -> Response:
        """Mide duración de la petición y emite un registro de auditoría legible."""
        start = time.perf_counter()
        response = await call_next(request)
        elapsed_ms = (time.perf_counter() - start) * 1000.0
        request_id = getattr(request.state, "request_id", "-")
        client_host = request.client.host if request.client else "unknown"
        logger.info(
            "request_id=%s client=%s method=%s path=%s status=%d duration_ms=%.2f",
            request_id,
            client_host,
            request.method,
            request.url.path,
            response.status_code,
            elapsed_ms,
        )
        return response
