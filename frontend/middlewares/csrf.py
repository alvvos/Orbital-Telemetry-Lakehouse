"""Middleware de protección CSRF mediante double-submit token firmado con HMAC-SHA256."""

from __future__ import annotations

import hashlib
import hmac
import secrets
from typing import Awaitable, Callable
from urllib.parse import parse_qs

from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import JSONResponse, Response

CSRF_COOKIE_NAME: str = "aiops_csrf_token"
CSRF_HEADER_NAME: str = "X-CSRF-Token"
CSRF_FORM_FIELD: str = "csrf_token"
MUTATING_METHODS: frozenset[str] = frozenset({"POST", "PUT", "PATCH", "DELETE"})


def sign_csrf_token(nonce: str, secret: str) -> str:
    """Firma un nonce aleatorio mediante HMAC-SHA256 para prevenir falsificación de cookies."""
    digest = hmac.new(secret.encode("utf-8"), nonce.encode("utf-8"), hashlib.sha256).hexdigest()
    return f"{nonce}.{digest}"


def verify_csrf_token(token: str, secret: str) -> bool:
    """Comprueba que un token CSRF tenga formato válido y firma HMAC íntegra."""
    if "." not in token:
        return False
    nonce, signature = token.split(".", 1)
    if len(nonce) < 16 or len(signature) != 64:
        return False
    expected = sign_csrf_token(nonce, secret)
    return hmac.compare_digest(token, expected)


class CsrfProtectionMiddleware(BaseHTTPMiddleware):
    """Protege formularios MPA contra Cross-Site Request Forgery sin depender de sesiones externas."""

    def __init__(self, app: Callable[..., Awaitable[Response]], secret: str, enabled: bool = True) -> None:
        """Inicializa el middleware con la clave de firma y el interruptor de activación."""
        super().__init__(app)
        self._secret = secret
        self._enabled = enabled

    async def dispatch(
        self,
        request: Request,
        call_next: Callable[[Request], Awaitable[Response]],
    ) -> Response:
        """Emite token CSRF en peticiones seguras y lo valida en peticiones mutantes."""
        existing_cookie = request.cookies.get(CSRF_COOKIE_NAME, "")
        cookie_valid = verify_csrf_token(existing_cookie, self._secret)
        token = existing_cookie if cookie_valid else sign_csrf_token(secrets.token_hex(16), self._secret)
        request.state.csrf_token = token

        if self._enabled and request.method in MUTATING_METHODS:
            submitted = await self._extract_submitted_token(request)
            if not (
                cookie_valid
                and submitted
                and hmac.compare_digest(existing_cookie, submitted)
            ):
                request_id = getattr(request.state, "request_id", "-")
                return JSONResponse(
                    status_code=403,
                    content={
                        "error": "Token CSRF ausente o inválido.",
                        "request_id": request_id,
                    },
                )

        response = await call_next(request)
        if not cookie_valid:
            response.set_cookie(
                key=CSRF_COOKIE_NAME,
                value=token,
                httponly=True,
                samesite="lax",
                path="/",
            )
        return response

    @staticmethod
    async def _extract_submitted_token(request: Request) -> str:
        """Obtiene el token CSRF desde cabecera HTTP o cuerpo de formulario URL-encoded."""
        header_token = request.headers.get(CSRF_HEADER_NAME, "").strip()
        if header_token:
            return header_token

        content_type = request.headers.get("content-type", "").lower()
        if "application/x-www-form-urlencoded" in content_type:
            raw_body = await request.body()
            parsed = parse_qs(raw_body.decode("utf-8", errors="ignore"))
            values = parsed.get(CSRF_FORM_FIELD)
            if values:
                return values[0].strip()
        return ""
