import os
import sys
import json
import math
import signal
import logging
from typing import Optional
from kafka import KafkaConsumer, KafkaProducer
from pydantic import ValidationError
from models import RawTelemetryEvent, ProcessedTelemetryEvent, DerivedAnalytics

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

G0 = 9.80665

BODY_CONSTANTS = {
    "Kerbin": {"mu": 3.5316e12, "radius": 600000.0},
    "Mun": {"mu": 6.5138398e10, "radius": 200000.0},
    "Minmus": {"mu": 1.7658e9, "radius": 60000.0},
}

class ETLEngine:
    """
    Motor de procesamiento en streaming que consume telemetría cruda de Kafka,
    aplica proyecciones vectoriales en ECI y diferencias finitas condicionadas
    al tiempo de misión (MET), y publica el estado enriquecido.
    """

    def __init__(self, broker_url: str):
        """
        Inicializa los clientes de Kafka y los registros de estado para
        operadores diferenciales causales.
        """
        self.consumer = KafkaConsumer(
            'telemetria.raw',
            bootstrap_servers=[broker_url],
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            auto_offset_reset='latest',
            group_id='etl_orbital_processor'
        )
        self.producer = KafkaProducer(
            bootstrap_servers=[broker_url],
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        self.prev_event: Optional[RawTelemetryEvent] = None
        self.prev_v_speed: Optional[float] = None
        self.running = False

    def calculate_analytics(self, current: RawTelemetryEvent) -> DerivedAnalytics:
        """
        Calcula las métricas aeroespaciales combinando proyección vectorial
        instantánea (velocidad radial y energía vis-viva) con derivadas
        temporales sobre el reloj de simulación (MET).
        """
        eng = current.engineering
        kin = current.kinematics
        orb = current.orbital

        body = BODY_CONSTANTS.get(orb.body_name, BODY_CONSTANTS["Kerbin"])
        mu = body["mu"]

        rx, ry, rz = kin.position_eci
        vx, vy, vz = kin.velocity_eci

        r_norm = math.sqrt(rx * rx + ry * ry + rz * rz)
        v_norm_sq = vx * vx + vy * vy + vz * vz

        if r_norm > 0.0:
            v_speed = (rx * vx + ry * vy + rz * vz) / r_norm
            g_local = mu / (r_norm * r_norm)
            orbital_energy = 0.5 * v_norm_sq - (mu / r_norm)
        else:
            v_speed = 0.0
            g_local = G0
            orbital_energy = 0.0

        v_accel = 0.0
        mass_flow = 0.0

        if self.prev_event is not None:
            if current.mission_id != self.prev_event.mission_id:
                logger.info(
                    "Cambio de mission_id detectado (%s -> %s). Reiniciando derivadas del ETL.",
                    self.prev_event.mission_id,
                    current.mission_id,
                )
            else:
                delta_met = current.mission_time - self.prev_event.mission_time

                if delta_met > 1e-5:
                    if self.prev_v_speed is not None:
                        v_accel = (v_speed - self.prev_v_speed) / delta_met

                    if eng.stage == self.prev_event.engineering.stage:
                        delta_mass = self.prev_event.engineering.total_mass - eng.total_mass
                        mass_flow = max(0.0, delta_mass / delta_met)
                    elif eng.specific_impulse > 0.0 and eng.thrust > 0.0:
                        mass_flow = eng.thrust / (eng.specific_impulse * G0)
                elif delta_met < 0.0:
                    logger.warning("Reinicio de MET detectado. Purgando estado histórico del ETL.")

        self.prev_event = current
        self.prev_v_speed = v_speed

        if eng.total_mass > eng.dry_mass > 0.0 and eng.specific_impulse > 0.0:
            delta_v = eng.specific_impulse * G0 * math.log(eng.total_mass / eng.dry_mass)
        else:
            delta_v = 0.0

        denom_weight = eng.total_mass * g_local
        twr = (eng.thrust / denom_weight) if denom_weight > 0.0 else 0.0

        thermal_stress = (
            eng.cockpit_temp / eng.cockpit_max_temp
            if eng.cockpit_max_temp > 0.0 else 0.0
        )

        return DerivedAnalytics(
            vertical_speed=round(v_speed, 2),
            vertical_acceleration=round(v_accel, 2),
            mass_flow_rate=round(mass_flow, 2),
            stage_delta_v=round(delta_v, 2),
            twr=round(twr, 3),
            specific_orbital_energy=round(orbital_energy, 2),
            thermal_stress_index=round(thermal_stress, 4)
        )

    def start(self) -> None:
        """
        Ejecuta el bucle bloqueante de suscripción, validando el contrato
        de entrada y publicando el evento enriquecido en Kafka.
        """
        self.running = True
        logger.info("Motor ETL iniciado. Procesando flujo desde 'telemetria.raw'...")

        try:
            for message in self.consumer:
                if not self.running:
                    break
                try:
                    raw_event = RawTelemetryEvent(**message.value)
                    analytics = self.calculate_analytics(raw_event)
                    processed_event = ProcessedTelemetryEvent(
                        **raw_event.model_dump(),
                        analytics=analytics
                    )
                    self.producer.send('telemetria.procesada', processed_event.model_dump())
                except ValidationError as ve:
                    logger.error(f"Esquema inválido descartado en ETL: {ve}")
                except Exception as e:
                    logger.error(f"Error procesando telemetría: {e}")
        finally:
            self.stop()

    def stop(self) -> None:
        """
        Vacía los buffers de salida y cierra ordenadamente los sockets de Kafka.
        """
        if self.running:
            logger.info("Deteniendo motor ETL...")
            self.running = False
            self.producer.flush()
            self.producer.close()
            self.consumer.close()
            logger.info("Motor ETL apagado correctamente.")

if __name__ == "__main__":
    broker = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    engine = ETLEngine(broker)

    def handle_shutdown(sig, frame):
        engine.stop()
        sys.exit(0)

    signal.signal(signal.SIGINT, handle_shutdown)
    signal.signal(signal.SIGTERM, handle_shutdown)

    engine.start()
