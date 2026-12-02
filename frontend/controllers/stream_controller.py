"""Controlador del canal WebSocket en tiempo real y endpoint de salud del servicio."""

from __future__ import annotations

import asyncio

from fastapi import Request, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse

from frontend.config import FrontendConfig
from frontend.services.flight_orchestrator import FlightOrchestrator
from frontend.services.kafka_consumer import LiveTelemetryHub


class StreamController:
    """Administra suscripciones WebSocket de telemetria.procesada y diagnósticos /health."""

    def __init__(
        self,
        config: FrontendConfig,
        telemetry_hub: LiveTelemetryHub,
        orchestrator: FlightOrchestrator,
    ) -> None:
        """Inyecta configuración, hub de telemetría Kafka y orquestador de vuelos."""
        self._config = config
        self._telemetry_hub = telemetry_hub
        self._orchestrator = orchestrator

    async def handle_telemetry_websocket(self, websocket: WebSocket) -> None:
        """Envía el estado inicial y retransmite eventos validados con heartbeat periódico."""
        await websocket.accept()
        queue = self._telemetry_hub.register_subscriber()
        try:
            initial = self._telemetry_hub.get_snapshot()
            await websocket.send_json(
                {
                    "type": "init",
                    "mission_id": self._orchestrator.active_mission_id,
                    "kafka_connected": initial["kafka_connected"],
                    "kafka_status_message": initial["kafka_status_message"],
                    "trail": initial["trail"],
                    "point": initial["latest_point"],
                    "assessment": initial["latest_assessment"],
                }
            )
            while True:
                try:
                    payload = await asyncio.wait_for(queue.get(), timeout=2.0)
                    await websocket.send_json(payload)
                except asyncio.TimeoutError:
                    status = self._telemetry_hub.get_snapshot()
                    await websocket.send_json(
                        {
                            "type": "heartbeat",
                            "mission_id": self._orchestrator.active_mission_id,
                            "kafka_connected": status["kafka_connected"],
                            "kafka_status_message": status["kafka_status_message"],
                            "simulator_running": self._orchestrator.is_simulator_running,
                        }
                    )
        except WebSocketDisconnect:
            return
        finally:
            self._telemetry_hub.unregister_subscriber(queue)

    def get_health(self, request: Request) -> JSONResponse:
        """Devuelve un estado técnico estructurado del servidor frontend."""
        snapshot = self._telemetry_hub.get_snapshot()
        return JSONResponse(
            content={
                "status": "ok",
                "request_id": getattr(request.state, "request_id", "-"),
                "kafka_connected": snapshot["kafka_connected"],
                "kafka_topic": self._config.kafka_processed_topic,
                "active_mission_id": self._orchestrator.active_mission_id,
                "simulator_running": self._orchestrator.is_simulator_running,
                "databricks_configured": self._config.is_databricks_configured,
                "registered_model": self._config.registered_model_full_name,
            }
        )
