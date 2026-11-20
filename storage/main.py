import os
import sys
import json
import signal
import logging
from datetime import datetime, timezone
from kafka import KafkaConsumer
from sqlmodel import SQLModel, Session, create_engine
from sqlalchemy import text
from models import TelemetryRecord

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# Configuración de base de datos
DB_URL = os.getenv("DATABASE_URL", "postgresql://admin:adminpassword@localhost:5432/orbital_db")
engine = create_engine(DB_URL, echo=False)
BATCH_SIZE = 50

def initialize_database():
    """Crea la estructura relacional y la convierte en Hypertable para TimescaleDB."""
    logger.info("Sincronizando esquema de base de datos...")
    SQLModel.metadata.create_all(engine)
    
    with engine.connect() as conn:
        try:
            # Comando exclusivo de TimescaleDB para particionamiento temporal automático
            conn.execute(text("SELECT create_hypertable('telemetry_history', 'time', if_not_exists => TRUE);"))
            conn.commit()
            logger.info("Hypertable de TimescaleDB configurada exitosamente.")
        except Exception as e:
            logger.warning(f"La Hypertable ya existe o hubo un aviso: {e}")

class StorageEngine:
    def __init__(self, broker_url: str):
        self.consumer = KafkaConsumer(
            'telemetria.procesada',
            bootstrap_servers=[broker_url],
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            auto_offset_reset='latest',
            group_id='storage_timescaledb_group'
        )
        self.running = False

    def start(self) -> None:
        self.running = True
        logger.info(f"Storage iniciado. Consumiendo lotes de {BATCH_SIZE} eventos...")
        
        batch = []
        with Session(engine) as session:
            try:
                for message in self.consumer:
                    if not self.running:
                        break
                    
                    data = message.value
                    
                    # Aplanado del JSON a modelo SQL
                    record = TelemetryRecord(
                        time=datetime.fromtimestamp(data["timestamp"], tz=timezone.utc),
                        mission_time=data["mission_time"],
                        vessel_status=data["vessel_status"],
                        latitude=data["kinematics"]["latitude"],
                        longitude=data["kinematics"]["longitude"],
                        altitude_asl=data["kinematics"]["altitude_asl"],
                        altitude_agl=data["kinematics"]["altitude_agl"],
                        surface_speed=data["kinematics"]["surface_speed"],
                        orbital_speed=data["kinematics"]["orbital_speed"],
                        stage=data["engineering"]["stage"],
                        total_mass=data["engineering"]["total_mass"],
                        thrust=data["engineering"]["thrust"],
                        throttle=data["engineering"]["throttle"],
                        g_force=data["engineering"]["g_force"],
                        dynamic_pressure=data["engineering"]["dynamic_pressure"],
                        vertical_speed=data["analytics"]["vertical_speed"],
                        vertical_acceleration=data["analytics"]["vertical_acceleration"],
                        mass_flow_rate=data["analytics"]["mass_flow_rate"],
                        stage_delta_v=data["analytics"]["stage_delta_v"],
                        twr=data["analytics"]["twr"],
                        specific_orbital_energy=data["analytics"]["specific_orbital_energy"],
                        thermal_stress_index=data["analytics"]["thermal_stress_index"]
                    )
                    
                    batch.append(record)
                    
                    # Inserción transaccional por bloques
                    if len(batch) >= BATCH_SIZE:
                        session.add_all(batch)
                        session.commit()
                        logger.debug(f"Lote de {BATCH_SIZE} registros guardado en PostgreSQL.")
                        batch.clear()
                        
            except Exception as e:
                logger.error(f"Error crítico en inserción: {e}")
                session.rollback()
            finally:
                # Volcar datos residuales si se apaga el motor
                if batch:
                    session.add_all(batch)
                    session.commit()

    def stop(self) -> None:
        if self.running:
            logger.info("Deteniendo motor de Storage...")
            self.running = False
            self.consumer.close()

if __name__ == "__main__":
    initialize_database()
    broker = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    storage_engine = StorageEngine(broker)

    def handle_shutdown(sig, frame):
        storage_engine.stop()
        sys.exit(0)

    signal.signal(signal.SIGINT, handle_shutdown)
    signal.signal(signal.SIGTERM, handle_shutdown)

    storage_engine.start()