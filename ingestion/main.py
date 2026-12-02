import json
import logging
import os
import re
import signal
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable, Optional

from infrastructure.messaging import EventPublisher
from infrastructure.sources import (
    KRPCSource,
    MockSource,
    TelemetrySource,
    generate_mission_id,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)

MISSION_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{2,80}$")


def _parse_bool(raw: Optional[str], default: bool) -> bool:
    if raw is None:
        return default
    normalized = raw.strip().lower()
    if normalized in {"1", "true", "yes", "on"}:
        return True
    if normalized in {"0", "false", "no", "off"}:
        return False
    return default


def _build_default_source_factory() -> Callable[[str], TelemetrySource]:
    source_kind = os.getenv("INGESTION_SOURCE", "mock").strip().lower()
    if source_kind == "krpc":
        return lambda mission_id: KRPCSource(mission_id=mission_id)
    return lambda mission_id: MockSource(mission_id=mission_id)


class IngestionEngine:
    """Motor de ingesta controlable (start/stop) con mission_id canónico en origen."""

    def __init__(
        self,
        source: Optional[TelemetrySource] = None,
        publisher: Any = None,
        frequency_hz: float = 10.0,
        source_factory: Optional[Callable[[str], TelemetrySource]] = None,
    ):
        self._lock = threading.RLock()
        self._stop_event = threading.Event()
        self._worker: Optional[threading.Thread] = None
        if source_factory is not None:
            self._source_factory: Callable[[str], TelemetrySource] = source_factory
        elif source is not None:
            self._source_factory = lambda _mid: source
        else:
            self._source_factory = lambda mid: MockSource(mission_id=mid)
        self.source: Optional[TelemetrySource] = source
        self.publisher = publisher
        self.frequency_hz = max(1.0, min(20.0, float(frequency_hz)))
        self.sleep_interval = 1.0 / self.frequency_hz
        self.running = False
        self.current_mission_id: Optional[str] = None
        self.published_events = 0

    def start(
        self,
        reset_source: bool = True,
        frequency_hz: Optional[float] = None,
        mission_id: Optional[str] = None,
    ) -> dict[str, Any]:
        """Inicia (o reinicia) el bucle de ingesta asignando un único mission_id en origen."""
        with self._lock:
            if self.running:
                if not reset_source:
                    return self.status()
                self.stop()

            if frequency_hz is not None:
                self.frequency_hz = max(1.0, min(20.0, float(frequency_hz)))
                self.sleep_interval = 1.0 / self.frequency_hz

            resolved_mission_id = (
                mission_id.strip()
                if isinstance(mission_id, str) and mission_id.strip()
                else generate_mission_id()
            )
            if reset_source or self.source is None:
                self.source = self._source_factory(resolved_mission_id)
            self.current_mission_id = getattr(self.source, "mission_id", resolved_mission_id)

            self._stop_event.clear()
            self.running = True
            self.published_events = 0
            self._worker = threading.Thread(
                target=self._run_loop,
                name="ingestion-telemetry-worker",
                daemon=True,
            )
            self._worker.start()
            logger.info(
                "Motor de ingesta iniciado (mission_id=%s, %.1f Hz).",
                self.current_mission_id,
                self.frequency_hz,
            )
            return self.status()

    def _run_loop(self) -> None:
        try:
            while not self._stop_event.is_set():
                source = self.source
                if source is None:
                    break
                event = source.read_telemetry()
                self.publisher.publish(event)
                self.published_events += 1
                self._stop_event.wait(self.sleep_interval)
        except Exception as exc:
            logger.error("Error crítico en el bucle de ingesta: %s", exc)
        finally:
            with self._lock:
                self.running = False

    def stop(self) -> dict[str, Any]:
        """Detiene la emisión actual manteniendo el contenedor operativo para nuevos vuelos."""
        with self._lock:
            was_running = self.running or (
                self._worker is not None and self._worker.is_alive()
            )
            self._stop_event.set()
            worker = self._worker
            self._worker = None
            self.running = False

        if worker is not None and worker.is_alive() and worker is not threading.current_thread():
            worker.join(timeout=3.0)

        with self._lock:
            if self.source is not None:
                try:
                    self.source.close()
                except Exception as exc:
                    logger.warning("Error cerrando la fuente de telemetría: %s", exc)
                self.source = None

            if hasattr(self.publisher, "flush"):
                try:
                    self.publisher.flush()
                except Exception as exc:
                    logger.warning("Error vaciando el productor Kafka: %s", exc)

            if was_running:
                logger.info(
                    "Motor de ingesta detenido (última misión=%s, en espera de señal HTTP).",
                    self.current_mission_id,
                )

            return self.status()

    def shutdown(self) -> None:
        """Apagado definitivo del motor y cierre del productor Kafka."""
        self.stop()
        if self.publisher is not None and hasattr(self.publisher, "close"):
            try:
                self.publisher.close()
            except Exception as exc:
                logger.warning("Error cerrando EventPublisher: %s", exc)
        logger.info("Apagado seguro completado.")

    def status(self) -> dict[str, Any]:
        """Devuelve el estado actual del motor para telemetría de control."""
        with self._lock:
            return {
                "running": self.running,
                "mission_id": self.current_mission_id,
                "frequency_hz": self.frequency_hz,
                "published_events": self.published_events,
            }


def create_control_server(
    engine: IngestionEngine,
    host: str = "0.0.0.0",
    port: int = 8001,
) -> ThreadingHTTPServer:
    """Crea un micro servidor HTTP interno para controlar start/stop del motor de ingesta."""

    class ControlRequestHandler(BaseHTTPRequestHandler):
        def _send_json(self, status_code: int, payload: dict[str, Any]) -> None:
            body = json.dumps(payload).encode("utf-8")
            self.send_response(status_code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _read_json_body(self) -> dict[str, Any]:
            length_raw = self.headers.get("Content-Length", "0")
            try:
                length = int(length_raw)
            except ValueError:
                return {}
            if length <= 0 or length > 4096:
                return {}
            raw = self.rfile.read(length)
            try:
                parsed = json.loads(raw.decode("utf-8"))
                return parsed if isinstance(parsed, dict) else {}
            except (UnicodeDecodeError, json.JSONDecodeError):
                return {}

        def do_GET(self) -> None:  # noqa: N802
            path = self.path.split("?", 1)[0]
            if path in {"/control/status", "/health"}:
                self._send_json(200, {"ok": True, **engine.status()})
                return
            self._send_json(404, {"ok": False, "error": "not_found"})

        def do_POST(self) -> None:  # noqa: N802
            path = self.path.split("?", 1)[0]
            if path == "/control/stop":
                state = engine.stop()
                self._send_json(200, {"ok": True, "action": "stop", **state})
                return
            if path == "/control/start":
                payload = self._read_json_body()
                raw_freq = payload.get("frequency_hz")
                freq: Optional[float] = None
                if raw_freq is not None:
                    try:
                        freq = float(raw_freq)
                    except (TypeError, ValueError):
                        self._send_json(400, {"ok": False, "error": "invalid_frequency_hz"})
                        return

                raw_mid = payload.get("mission_id")
                mission_id: Optional[str] = None
                if raw_mid is not None:
                    cleaned = str(raw_mid).strip()
                    if not MISSION_ID_PATTERN.match(cleaned):
                        self._send_json(400, {"ok": False, "error": "invalid_mission_id"})
                        return
                    mission_id = cleaned

                reset = bool(payload.get("reset", True))
                state = engine.start(
                    reset_source=reset,
                    frequency_hz=freq,
                    mission_id=mission_id,
                )
                self._send_json(200, {"ok": True, "action": "start", **state})
                return
            self._send_json(404, {"ok": False, "error": "not_found"})

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            logger.info("HTTP control %s - " + format, self.address_string(), *args)

    return ThreadingHTTPServer((host, port), ControlRequestHandler)


if __name__ == "__main__":
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    control_host = os.getenv("INGESTION_CONTROL_HOST", "0.0.0.0")
    control_port = int(os.getenv("INGESTION_CONTROL_PORT", "8001"))
    auto_start = _parse_bool(os.getenv("INGESTION_AUTO_START"), True)
    default_freq = float(os.getenv("INGESTION_FREQUENCY_HZ", "10"))

    publisher = EventPublisher(bootstrap_servers=bootstrap, topic="telemetria.raw")
    engine = IngestionEngine(
        source_factory=_build_default_source_factory(),
        publisher=publisher,
        frequency_hz=default_freq,
    )
    control_server = create_control_server(
        engine=engine,
        host=control_host,
        port=control_port,
    )

    def handle_shutdown(sig: int, _frame: Any) -> None:
        logger.info("Señal %s recibida, cerrando servidor de control y motor...", sig)
        threading.Thread(target=control_server.shutdown, daemon=True).start()

    signal.signal(signal.SIGINT, handle_shutdown)
    signal.signal(signal.SIGTERM, handle_shutdown)

    if auto_start:
        engine.start(reset_source=True)
    else:
        logger.info("Motor de ingesta en espera (INGESTION_AUTO_START=false).")

    logger.info(
        "Micro servidor HTTP de control escuchando en http://%s:%s",
        control_host,
        control_port,
    )
    try:
        control_server.serve_forever()
    finally:
        control_server.server_close()
        engine.shutdown()
        sys.exit(0)
