"""Middleware de cabeceras de seguridad HTTP para protección del servidor MPA."""

from __future__ import annotations

from typing import Awaitable, Callable

from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import Response

CSP_POLICY: str = (
    "default-src 'self'; "
    "script-src 'self' https://cdn.jsdelivr.net https://cdn.plot.ly 'unsafe-inline'; "
    "style-src 'self' 'unsafe-inline'; "
    "img-src 'self' data: blob:; "
    "connect-src 'self' ws: wss:; "
    "font-src 'self' data:; "
    "worker-src 'self' blob:; "
    "frame-ancestors 'self';"
)


class SecurityHeadersMiddleware(BaseHTTPMiddleware):
    """Añade cabeceras defensivas estándar y política CSP compatible con WebGL 3D."""

    async def dispatch(
        self,
        request: Request,
        call_next: Callable[[Request], Awaitable[Response]],
    ) -> Response:
        """Adjunta cabeceras de endurecimiento a todas las respuestas HTTP."""
        response = await call_next(request)
        response.headers.setdefault("X-Content-Type-Options", "nosniff")
        response.headers.setdefault("X-Frame-Options", "SAMEORIGIN")
        response.headers.setdefault("Referrer-Policy", "strict-origin-when-cross-origin")
        response.headers.setdefault("Permissions-Policy", "geolocation=(), microphone=(), camera=()")
        response.headers.setdefault("Content-Security-Policy", CSP_POLICY)
        return response
