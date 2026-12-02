"""Middleware de trazabilidad que asigna y propaga X-Request-ID en cada petición."""

from __future__ import annotations

import re
import uuid
from typing import Awaitable, Callable

from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import Response

SAFE_REQUEST_ID_PATTERN: re.Pattern[str] = re.compile(r"^[A-Za-z0-9._-]{8,64}$")


class RequestIdMiddleware(BaseHTTPMiddleware):
    """Inyecta un identificador único de correlación en request.state y en la respuesta HTTP."""

    async def dispatch(
        self,
        request: Request,
        call_next: Callable[[Request], Awaitable[Response]],
    ) -> Response:
        """Resuelve o genera X-Request-ID y lo añade a las cabeceras de respuesta."""
        incoming = request.headers.get("X-Request-ID", "").strip()
        request_id = incoming if SAFE_REQUEST_ID_PATTERN.match(incoming) else uuid.uuid4().hex
        request.state.request_id = request_id
        response = await call_next(request)
        response.headers["X-Request-ID"] = request_id
        return response
