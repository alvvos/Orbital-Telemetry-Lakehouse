import json
import logging
from kafka import KafkaProducer
from domain.models import RawTelemetryEvent

logger = logging.getLogger(__name__)


class EventPublisher:
    """Publicador asíncrono de eventos de telemetría hacia Apache Kafka."""

    def __init__(self, bootstrap_servers: list[str] | str, topic: str):
        self.topic = topic
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            retries=3,
        )

    def publish(self, event: RawTelemetryEvent) -> None:
        self.producer.send(self.topic, event.model_dump())
        logger.debug(
            "Publicado MET %ss -> Alt: %sm",
            event.mission_time,
            event.kinematics.altitude_asl,
        )

    def flush(self) -> None:
        """Vacía el buffer del productor sin cerrar la conexión con Kafka."""
        self.producer.flush(timeout=2.0)

    def close(self) -> None:
        self.producer.flush(timeout=2.0)
        self.producer.close()
