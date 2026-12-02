"""Consumidor independiente del topic telemetria.procesada con fan-out WebSocket."""

from __future__ import annotations

import asyncio
import logging
import threading
from collections import deque
from typing import Any

from frontend.config import FrontendConfig
from frontend.domain.models import FlightTrajectoryPoint, LiveAnomalyAssessment
from frontend.services.flight_orchestrator import FlightOrchestrator
from frontend.services.history_repository import FlightHistoryRepository
from frontend.services.model_registry_client import ModelRegistryClient
from frontend.validators.telemetry_validator import (
    TelemetryValidationError,
    TelemetryValidator,
)

logger = logging.getLogger(__name__)

MET_RESET_EPSILON: float = 1e-5


class LiveTelemetryHub:
    """Ingiere telemetria.procesada en segundo plano, persiste en SQLite y difunde en vivo."""

    def __init__(
        self,
        config: FrontendConfig,
        history_repo: FlightHistoryRepository,
        orchestrator: FlightOrchestrator,
        model_client: ModelRegistryClient,
    ) -> None:
        """Inicializa buffers circulares, cola de suscriptores y estado de conexión Kafka."""
        self._config = config
        self._history_repo = history_repo
        self._orchestrator = orchestrator
        self._model_client = model_client
        self._lock = threading.RLock()
        self._buffer: deque[FlightTrajectoryPoint] = deque(maxlen=config.live_buffer_size)
        self._latest_point: FlightTrajectoryPoint | None = None
        self._latest_assessment: LiveAnomalyAssessment | None = None
        self._last_mission_id: str | None = None
        self._last_met: float | None = None
        self._event_counter: int = 0
        self._invalid_counter: int = 0
        self._kafka_connected: bool = False
        self._kafka_status_message: str = "Esperando conexión con Kafka"
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._subscribers: set[asyncio.Queue[dict[str, Any]]] = set()

    def attach_event_loop(self, loop: asyncio.AbstractEventLoop) -> None:
        """Asocia el bucle asyncio del servidor FastAPI para entregas WebSocket seguras."""
        with self._lock:
            self._loop = loop

    def start(self) -> None:
        """Lanza el hilo consumidor de Kafka si está habilitado en configuración."""
        if not self._config.enable_kafka_consumer:
            self._kafka_status_message = "Consumidor Kafka deshabilitado por configuración"
            return
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(
            target=self._consume_loop,
            name="frontend-kafka-telemetry",
            daemon=True,
        )
        self._thread.start()

    def stop(self) -> None:
        """Detiene ordenadamente el consumidor Kafka."""
        self._stop_event.set()
        if self._thread is not None and self._thread.is_alive():
            self._thread.join(timeout=3.0)
        self._thread = None

    def reset_live_buffer(self) -> None:
        """Limpia la estela 3D en memoria al iniciar un vuelo nuevo."""
        with self._lock:
            self._buffer.clear()
            self._latest_point = None
            self._latest_assessment = None
            self._last_mission_id = None
            self._last_met = None
            self._event_counter = 0

    def register_subscriber(self) -> asyncio.Queue[dict[str, Any]]:
        """Crea y registra una cola de mensajes en vivo para un cliente WebSocket."""
        queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=32)
        with self._lock:
            self._subscribers.add(queue)
        return queue

    def unregister_subscriber(self, queue: asyncio.Queue[dict[str, Any]]) -> None:
        """Elimina la suscripción al desconectarse un cliente WebSocket."""
        with self._lock:
            self._subscribers.discard(queue)

    def get_snapshot(self) -> dict[str, Any]:
        """Devuelve el estado instantáneo del stream para renderizado SSR o carga inicial."""
        with self._lock:
            return {
                "kafka_connected": self._kafka_connected,
                "kafka_status_message": self._kafka_status_message,
                "topic": self._config.kafka_processed_topic,
                "event_counter": self._event_counter,
                "invalid_counter": self._invalid_counter,
                "latest_point": (
                    self._latest_point.model_dump() if self._latest_point else None
                ),
                "latest_assessment": (
                    self._latest_assessment.model_dump()
                    if self._latest_assessment
                    else None
                ),
                "trail": [point.model_dump() for point in self._buffer],
            }

    def ingest_raw_message(self, payload: bytes | str | dict[str, Any]) -> FlightTrajectoryPoint | None:
        """Valida, evalúa, persiste y difunde un mensaje del topic telemetria.procesada."""
        try:
            event = TelemetryValidator.parse_message(payload)
        except TelemetryValidationError as exc:
            with self._lock:
                self._invalid_counter += 1
            logger.debug("Mensaje de telemetría descartado por contrato: %s", exc)
            return None

        assessment = self._model_client.evaluate_live_point(event)
        point = TelemetryValidator.to_trajectory_point(
            event=event,
            anomaly_score=assessment.score,
            is_anomaly=assessment.is_anomaly,
        )

        with self._lock:
            mission_id = self._orchestrator.ensure_observed_flight(
                mission_id=event.mission_id,
                event_timestamp=point.timestamp,
                body_name=point.body_name,
            )
            if mission_id is None:
                return None

            is_new_mission = (
                self._last_mission_id is not None and self._last_mission_id != mission_id
            )
            is_met_reset = (
                self._last_met is not None
                and point.mission_time < (self._last_met - MET_RESET_EPSILON)
            )
            self._last_mission_id = mission_id
            self._last_met = point.mission_time
            if is_new_mission or is_met_reset:
                self._buffer.clear()
                self._event_counter = 0

            self._event_counter += 1
            store_sample = (self._event_counter % self._config.history_sample_stride == 0) or (
                self._event_counter == 1
            )
            self._buffer.append(point)
            self._latest_point = point
            self._latest_assessment = assessment

        self._history_repo.record_telemetry_point(
            mission_id=mission_id,
            point=point,
            store_sample=store_sample,
        )
        self._broadcast(
            {
                "type": "telemetry",
                "mission_id": mission_id,
                "point": point.model_dump(),
                "assessment": assessment.model_dump(),
                "kafka_connected": self._kafka_connected,
            }
        )
        return point

    def _broadcast(self, message: dict[str, Any]) -> None:
        """Envía el mensaje a todos los clientes WebSocket conectados sin bloquear Kafka."""
        with self._lock:
            loop = self._loop
            subscribers = list(self._subscribers)

        if loop is None or loop.is_closed() or not subscribers:
            return

        def _deliver() -> None:
            for queue in subscribers:
                if queue.full():
                    try:
                        queue.get_nowait()
                    except asyncio.QueueEmpty:
                        pass
                try:
                    queue.put_nowait(message)
                except asyncio.QueueFull:
                    pass

        try:
            loop.call_soon_threadsafe(_deliver)
        except RuntimeError:
            pass

    def _consume_loop(self) -> None:
        """Bucle tolerante a fallos con reconexión exponencial sobre telemetria.procesada."""
        retry_delay = 1.0
        while not self._stop_event.is_set():
            consumer = None
            try:
                from kafka import KafkaConsumer

                consumer = KafkaConsumer(
                    self._config.kafka_processed_topic,
                    bootstrap_servers=self._config.kafka_bootstrap_servers,
                    group_id=self._config.kafka_group_id,
                    auto_offset_reset=self._config.kafka_auto_offset_reset,
                    enable_auto_commit=True,
                    consumer_timeout_ms=1000,
                )
                with self._lock:
                    self._kafka_connected = True
                    self._kafka_status_message = (
                        f"Conectado a {self._config.kafka_processed_topic}"
                    )
                retry_delay = 1.0

                while not self._stop_event.is_set():
                    batches = consumer.poll(timeout_ms=500, max_records=100)
                    for records in batches.values():
                        for record in records:
                            if self._stop_event.is_set():
                                break
                            self.ingest_raw_message(record.value)
            except Exception as exc:
                with self._lock:
                    self._kafka_connected = False
                    self._kafka_status_message = (
                        f"Reintentando conexión Kafka ({exc.__class__.__name__})"
                    )
                logger.warning(
                    "Consumidor Kafka frontend sin conexión (%s). Reintento en %.1fs.",
                    exc,
                    retry_delay,
                )
                self._stop_event.wait(retry_delay)
                retry_delay = min(retry_delay * 2.0, 15.0)
            finally:
                if consumer is not None:
                    try:
                        consumer.close()
                    except Exception:
                        pass
