import json
import logging
from kafka import KafkaProducer
from domain.models import RawTelemetryEvent

logger = logging.getLogger(__name__)

class EventPublisher:
    """Publicador asíncrono de eventos de telemetría hacia Apache Kafka."""
    def __init__(self, bootstrap_servers: list[str], topic: str):
        self.topic = topic
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            retries=3
        )

    def publish(self, event: RawTelemetryEvent) -> None:
        self.producer.send(self.topic, event.model_dump())
        logger.debug(f"Publicado MET {event.mission_time}s -> Alt: {event.kinematics.altitude_asl}m")

    def close(self) -> None:
        self.producer.flush()
        self.producer.close()
