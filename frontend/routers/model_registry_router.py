"""Router del Model Registry de Unity Catalog y resultados MLflow."""

from __future__ import annotations

from fastapi import APIRouter, Query, Request
from fastapi.responses import RedirectResponse, Response

from frontend.controllers.model_registry_controller import ModelRegistryController


def build_model_registry_router(controller: ModelRegistryController) -> APIRouter:
    """Construye el router de inspección del Model Registry y experimentos MLflow."""
    router = APIRouter(prefix="/models", tags=["models"])

    @router.get("")
    def models_index_page(
        request: Request,
        threshold: str = Query(default="0.0"),
        mission_id: str = Query(default=""),
        msg: str = Query(default=""),
        level: str = Query(default="info"),
    ) -> Response:
        """Renderiza las versiones del modelo registrado, runs y predicciones."""
        return controller.render_models_page(
            request=request,
            threshold=threshold,
            mission_id=mission_id,
            msg=msg,
            level=level,
        )

    @router.get("/versions/{version}")
    def model_version_detail_page(
        request: Request,
        version: str,
        threshold: str = Query(default="0.0"),
        mission_id: str = Query(default=""),
    ) -> Response:
        """Renderiza el Model Registry resaltando una versión concreta del modelo."""
        return controller.render_models_page(
            request=request,
            threshold=threshold,
            mission_id=mission_id,
            selected_version=version,
        )

    @router.post("/refresh")
    def refresh_models_action() -> RedirectResponse:
        """Fuerza la recarga de versiones y métricas desde Databricks."""
        return controller.refresh_registry()

    return router
