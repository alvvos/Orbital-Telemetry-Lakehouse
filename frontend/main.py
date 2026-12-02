"""Punto de entrada y factory ASGI del servidor MPA de AIOps Orbital."""

from __future__ import annotations

import asyncio
import hashlib
import logging
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import AsyncIterator

from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates

from frontend.config import FrontendConfig
from frontend.controllers.dashboard_controller import DashboardController
from frontend.controllers.flight_controller import FlightController
from frontend.controllers.history_controller import HistoryController
from frontend.controllers.model_registry_controller import ModelRegistryController
from frontend.controllers.stream_controller import StreamController
from frontend.middlewares.csrf import CsrfProtectionMiddleware
from frontend.middlewares.error_handler import register_error_handlers
from frontend.middlewares.logging_middleware import StructuredLoggingMiddleware
from frontend.middlewares.request_id import RequestIdMiddleware
from frontend.middlewares.security_headers import SecurityHeadersMiddleware
from frontend.routers.dashboard_router import build_dashboard_router
from frontend.routers.flight_router import build_flight_router
from frontend.routers.history_router import build_history_router
from frontend.routers.model_registry_router import build_model_registry_router
from frontend.routers.stream_router import build_stream_router
from frontend.services.flight_orchestrator import FlightOrchestrator
from frontend.services.history_repository import FlightHistoryRepository
from frontend.services.kafka_consumer import LiveTelemetryHub
from frontend.services.model_registry_client import ModelRegistryClient

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)

BASE_DIR = Path(__file__).resolve().parent


@dataclass
class ServiceContainer:
    """Contenedor de dependencias del servidor MPA para inyección limpia y testabilidad."""

    config: FrontendConfig
    history_repo: FlightHistoryRepository
    model_client: ModelRegistryClient
    orchestrator: FlightOrchestrator
    telemetry_hub: LiveTelemetryHub
    templates: Jinja2Templates


STATUS_LABELS: dict[str, str] = {
    "ALL": "Todos",
    "RUNNING": "En curso",
    "COMPLETED": "Completado",
    "STOPPED": "Detenido",
    "ARCHIVED": "Archivado",
    "READY": "Listo",
    "PENDING_REGISTRATION": "Pendiente",
    "FAILED_REGISTRATION": "Error de registro",
    "ORBITING": "En órbita",
    "SUB_ORBITAL": "Suborbital",
    "FLYING": "En ascenso",
    "PRE_LAUNCH": "En plataforma",
    "LANDED": "Aterrizado",
    "SPLASHED": "Amerizado",
    "ESCAPING": "Trayectoria de escape",
}

ORIGIN_LABELS: dict[str, str] = {
    "ALL": "Todos",
    "LOCAL": "Local",
    "DATABRICKS": "Databricks",
}

SOURCE_MODE_LABELS: dict[str, str] = {
    "SIMULATED_ASCENT": "Simulación nominal",
    "SIMULATED_ANOMALY": "Simulación con anomalía",
    "KAFKA_OBSERVE": "Observación Kafka",
    "INGESTION_ENGINE": "Motor de ingesta (HTTP)",
}


def _format_label(value: str | None, mapping: dict[str, str]) -> str:
    """Traduce códigos internos en mayúsculas a etiquetas en español con capitalización natural."""
    if not value:
        return "-"
    key = str(value).strip().upper()
    if key in mapping:
        return mapping[key]
    return str(value).replace("_", " ").capitalize()


def _format_utc_timestamp(value: float | int | None) -> str:
    """Formatea marcas temporales UNIX en segundos o milisegundos como UTC legible."""
    if value is None:
        return "-"
    numeric = float(value)
    if numeric > 1e12:
        numeric /= 1000.0
    try:
        return datetime.fromtimestamp(numeric, tz=timezone.utc).strftime(
            "%Y-%m-%d %H:%M:%S UTC"
        )
    except (OSError, OverflowError, ValueError):
        return "-"


def _compute_assets_version() -> str:
    """Calcula un hash corto de CSS y JS para evitar caché obsoleta en el navegador."""
    digest = hashlib.sha256()
    static_dir = BASE_DIR / "static"
    for rel in sorted(static_dir.rglob("*")):
        if rel.is_file() and rel.suffix in {".css", ".js"}:
            digest.update(rel.read_bytes())
    return digest.hexdigest()[:10]


def _build_templates() -> Jinja2Templates:
    """Inicializa Jinja2 con filtros de formato aeroespacial y fechas UTC."""
    templates = Jinja2Templates(directory=str(BASE_DIR / "templates"))
    templates.env.globals["asset_v"] = _compute_assets_version()
    templates.env.filters["fmt_ts"] = _format_utc_timestamp
    templates.env.filters["fmt_status"] = lambda v: _format_label(v, STATUS_LABELS)
    templates.env.filters["fmt_origin"] = lambda v: _format_label(v, ORIGIN_LABELS)
    templates.env.filters["fmt_mode"] = lambda v: _format_label(v, SOURCE_MODE_LABELS)
    return templates


def build_default_container(config: FrontendConfig | None = None) -> ServiceContainer:
    """Instancia todos los servicios del frontend respetando inversión de dependencias."""
    active_config = config or FrontendConfig.from_env()
    history_repo = FlightHistoryRepository(active_config.sqlite_db_path)
    model_client = ModelRegistryClient(active_config)
    orchestrator = FlightOrchestrator(
        config=active_config,
        history_repo=history_repo,
    )
    telemetry_hub = LiveTelemetryHub(
        config=active_config,
        history_repo=history_repo,
        orchestrator=orchestrator,
        model_client=model_client,
    )
    orchestrator.set_reset_live_buffer_callback(telemetry_hub.reset_live_buffer)
    templates = _build_templates()
    return ServiceContainer(
        config=active_config,
        history_repo=history_repo,
        model_client=model_client,
        orchestrator=orchestrator,
        telemetry_hub=telemetry_hub,
        templates=templates,
    )


def create_app(
    config: FrontendConfig | None = None,
    container: ServiceContainer | None = None,
) -> FastAPI:
    """Construye la aplicación FastAPI MPA con middlewares, validadores, controladores y routers."""
    services = container or build_default_container(config)

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        """Gestiona el ciclo de vida del consumidor Kafka, simulador y repositorio SQLite."""
        services.telemetry_hub.attach_event_loop(asyncio.get_running_loop())
        services.telemetry_hub.start()
        try:
            yield
        finally:
            services.orchestrator.shutdown()
            services.telemetry_hub.stop()
            services.history_repo.close()

    app = FastAPI(
        title="AIOps Orbital — Centro de Control MPA",
        version="1.0.0",
        lifespan=lifespan,
    )
    app.state.services = services

    app.add_middleware(
        CsrfProtectionMiddleware,
        secret=services.config.csrf_secret,
        enabled=services.config.csrf_enabled,
    )
    app.add_middleware(SecurityHeadersMiddleware)
    app.add_middleware(StructuredLoggingMiddleware)
    app.add_middleware(RequestIdMiddleware)

    register_error_handlers(app, services.templates)

    app.mount(
        "/static",
        StaticFiles(directory=str(BASE_DIR / "static")),
        name="static",
    )

    dashboard_controller = DashboardController(
        templates=services.templates,
        history_repo=services.history_repo,
        orchestrator=services.orchestrator,
        telemetry_hub=services.telemetry_hub,
        model_client=services.model_client,
    )
    flight_controller = FlightController(
        templates=services.templates,
        orchestrator=services.orchestrator,
        telemetry_hub=services.telemetry_hub,
        model_client=services.model_client,
    )
    history_controller = HistoryController(
        templates=services.templates,
        history_repo=services.history_repo,
        orchestrator=services.orchestrator,
        model_client=services.model_client,
    )
    model_controller = ModelRegistryController(
        templates=services.templates,
        model_client=services.model_client,
        history_repo=services.history_repo,
    )
    stream_controller = StreamController(
        config=services.config,
        telemetry_hub=services.telemetry_hub,
        orchestrator=services.orchestrator,
    )

    app.include_router(build_dashboard_router(dashboard_controller))
    app.include_router(build_flight_router(flight_controller))
    app.include_router(build_history_router(history_controller))
    app.include_router(build_model_registry_router(model_controller))
    app.include_router(build_stream_router(stream_controller))

    return app


app = create_app()
