import time
import logging
import signal
import sys
import os
from infrastructure.sources import TelemetrySource, MockSource, KRPCSource
from infrastructure.messaging import EventPublisher

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class IngestionEngine:
    def __init__(self, source: TelemetrySource, publisher: EventPublisher, frequency_hz: int = 10):
        self.source = source
        self.publisher = publisher
        self.sleep_interval = 1.0 / frequency_hz
        self.running = False

    def start(self) -> None:
        self.running = True
        logger.info("Motor de ingesta iniciado.")
        try:
            while self.running:
                event = self.source.read_telemetry()
                self.publisher.publish(event)
                time.sleep(self.sleep_interval)
        except Exception as e:
            logger.error(f"Error crítico en el bucle de ingesta: {e}")
        finally:
            self.stop()

    def stop(self) -> None:
        if self.running:
            logger.info("Deteniendo servicios...")
            self.running = False
            self.source.close()
            self.publisher.close()
            logger.info("Apagado seguro completado.")

if __name__ == "__main__":
    source = MockSource() 
    publisher = EventPublisher(bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"), topic='telemetria.raw')
    
    engine = IngestionEngine(source=source, publisher=publisher, frequency_hz=10)

    def handle_shutdown(sig, frame):
        engine.stop()
        sys.exit(0)

    signal.signal(signal.SIGINT, handle_shutdown)
    signal.signal(signal.SIGTERM, handle_shutdown)

    engine.start()
