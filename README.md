# AIOps Orbital — Orbital Telemetry Lakehouse

![Architecture](https://img.shields.io/badge/Architecture-Lambda%20%2B%20Medallion-2563eb?style=flat-square)
![Python](https://img.shields.io/badge/Python-3.11-3776ab?style=flat-square&logo=python&logoColor=white)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-KRaft-231f20?style=flat-square&logo=apachekafka&logoColor=white)
![TimescaleDB](https://img.shields.io/badge/TimescaleDB-PostgreSQL%2015-fdb515?style=flat-square&logo=postgresql&logoColor=black)
![Databricks](https://img.shields.io/badge/Databricks-Serverless%20%2B%20Delta%20Lake-ff3621?style=flat-square&logo=databricks&logoColor=white)
![MLflow](https://img.shields.io/badge/MLflow-Unity%20Catalog-0194e2?style=flat-square&logo=mlflow&logoColor=white)

Plataforma modular de telemetría aeroespacial, analítica multivuelo y MLOps desarrollada para **AIOps Orbital** (TFG — Doble Grado en Matemáticas e Ingeniería del Software).

El sistema implementa una **arquitectura Lambda** que desacopla de forma estricta dos planos de ejecución:

1. **Capa de velocidad local (Docker Compose — 100 % offline):** captura telemetría de vuelo desde **Kerbal Space Program (`kRPC`)** o desde un generador físico sintético (`MockSource`), valida contratos estrictos con **Pydantic**, calcula magnitudes aeroespaciales derivadas en tiempo real y persiste series temporales en **TimescaleDB** sobre **Apache Kafka (KRaft)**. Ningún fallo de red o indisponibilidad en la nube afecta a esta capa.
2. **Capa analítica Lakehouse y MLOps (Databricks Serverless + Unity Catalog):** un puente desacoplado (`lakehouse_exporter`) serializa micro-lotes en **Apache Parquet** y los sube a un **Unity Catalog Volume** con degradación controlada a *spool* local y *backoff* exponencial. Sobre esos lotes se ejecuta un pipeline **Medallion** en **Delta Lake** (**Bronze → Silver → Gold**) y entrenamiento reproducible con **MLflow**.

---

## Arquitectura Lambda completa

```mermaid
flowchart LR
    subgraph INGESTA["1. Origen e ingesta local"]
        direction TB
        KSP["KSP + kRPC"]
        MOCK["MockSource (ECI)"]
        ING["ingestion (10 Hz)"]
        T_RAW[("Kafka: telemetria.raw")]
        ETL["etl (fisica derivada)"]
        T_PROC[("Kafka: telemetria.procesada")]

        KSP --> ING
        MOCK --> ING
        ING --> T_RAW
        T_RAW --> ETL
        ETL --> T_PROC
    end

    subgraph VELOCIDAD["2A. Capa de velocidad — Local Docker (offline)"]
        direction LR
        STOR["storage (SQLModel)"]
        TSDB[("TimescaleDB: telemetry_history")]
        STOR --> TSDB
    end

    subgraph OPERACION["2B. Operacion AIOps (vision TFG)"]
        direction LR
        INF["Inferencia y prediccion conforme"]
        AGENT["Agente RCLP y verificador"]
        UI["Panel operador (HITL)"]
        INF -.-> AGENT
        AGENT -.-> UI
    end

    subgraph PUENTE["3. Puente local a nube"]
        direction TB
        EXP["lakehouse_exporter (Parquet / PyArrow)"]
        SPOOL[("Spool local (backoff exponencial)")]
        EXP <--> SPOOL
    end

    subgraph DATABRICKS["4. Databricks Serverless — Unity Catalog y Medallion (Delta Lake)"]
        direction LR
        VOL[("UC Volumes: raw_telemetry y checkpoints")]
        BRONZE["Bronze: bronze_telemetry (Auto Loader)"]
        SILVER["Silver: silver_telemetry (MERGE + staging)"]
        GOLD["Gold: flight_window_features y mission_summary"]
        MLOPS["MLOps: IsolationForest + MLflow + UC Registry"]
        PRED[("Gold: gold_anomaly_predictions")]

        VOL --> BRONZE
        BRONZE --> SILVER
        SILVER --> GOLD
        GOLD --> MLOPS
        MLOPS --> PRED
    end

    T_PROC --> STOR
    T_PROC -.-> INF
    T_PROC --> EXP
    EXP -->|"databricks-sdk"| VOL
    MLOPS -.->|"modelo versionado"| INF

    classDef local fill:#dbeafe,stroke:#2563eb,color:#0f172a
    classDef bridge fill:#fef3c7,stroke:#d97706,color:#0f172a
    classDef bronze fill:#fed7aa,stroke:#c2410c,color:#0f172a
    classDef silver fill:#e2e8f0,stroke:#475569,color:#0f172a
    classDef gold fill:#fef08a,stroke:#ca8a04,color:#0f172a
    classDef ml fill:#dcfce7,stroke:#15803d,color:#0f172a
    classDef ops fill:#f3e8ff,stroke:#7e22ce,color:#0f172a

    class KSP,MOCK,ING,T_RAW,ETL,T_PROC,STOR,TSDB local
    class EXP,SPOOL bridge
    class VOL,MLOPS ml
    class BRONZE bronze
    class SILVER silver
    class GOLD,PRED gold
    class INF,AGENT,UI ops
```

---

## Flujo de datos Medallion y trazabilidad MLOps

El pipeline en `databricks/` transforma los micro-lotes Parquet en tablas Delta curadas, *features* estrictamente causales y modelos versionados con linaje completo hacia la versión Delta de los datos de entrada:

```mermaid
flowchart TB
    P["Micro-lotes Apache Parquet
    /Volumes/catalog/schema/raw_telemetry/mission_id=.../dt=.../"]
    B["Bronze: bronze_telemetry
    Auto Loader (cloudFiles, trigger availableNow=True)
    Esquema inmutable + _ingested_at, _source_file, _rescued_data"]
    S["Silver: silver_telemetry
    MERGE idempotente por (mission_id, event_timestamp)
    Validacion fisica estricta, deteccion de staging y residuo Vis-Viva"]
    GF["Gold: gold_flight_window_features
    Ventanas fijas de 5 s de MET + medias moviles causales de 15 s
    Cero fuga de informacion futura"]
    GK["Gold: gold_mission_summary
    Indicadores ejecutivos por vuelo (altitud max, Q max, orbita alcanzada)"]
    TR["MLOps: train_anomaly_detector
    Split causal cronologico + SimpleImputer + StandardScaler + IsolationForest"]
    ML["MLflow + Unity Catalog Model Registry
    Experimento, parametros, metricas, firma y gold_delta_version
    Modelo: catalog.schema.orbital_anomaly_detector"]
    GP["Gold: gold_anomaly_predictions
    anomaly_score, is_anomaly, mlflow_run_id, gold_delta_version"]

    P --> B
    B --> S
    S --> GF
    S --> GK
    GF --> TR
    TR --> ML
    TR --> GP

    classDef bronze fill:#fed7aa,stroke:#c2410c,color:#0f172a
    classDef silver fill:#e2e8f0,stroke:#475569,color:#0f172a
    classDef gold fill:#fef08a,stroke:#ca8a04,color:#0f172a
    classDef ml fill:#dcfce7,stroke:#15803d,color:#0f172a

    class B bronze
    class S silver
    class GF,GK,GP gold
    class TR,ML ml
```

---

## Componentes del sistema

| Módulo | Plano | Responsabilidad principal | Contrato / Salida |
| :--- | :--- | :--- | :--- |
| `ingestion/` | Velocidad (local) | Extrae telemetría a 10 Hz desde `KRPCSource` o `MockSource` (ascenso + propagación kepleriana 3D en marco ECI). | `RawTelemetryEvent` → topic `telemetria.raw` |
| `etl/` | Velocidad (local) | Valida contratos y calcula velocidad vertical por proyección ECI, aceleración vertical, caudal másico (controlando cambios de etapa), $\Delta v$ de Tsiolkovsky, TWR local, energía orbital Vis-Viva y estrés térmico. | `ProcessedTelemetryEvent` → topic `telemetria.procesada` |
| `storage/` | Velocidad (local) | Consume `telemetria.procesada` en lotes (`BATCH_SIZE = 50`) y persiste series temporales locales. | `TelemetryRecord` → TimescaleDB `telemetry_history` |
| `lakehouse_exporter/` | Puente local → nube | Consumidor independiente (`lakehouse_exporter_group`), segmentación automática de `mission_id`, serialización con esquema explícito `pyarrow.Schema`, *spool* offline y subida con *backoff* exponencial vía `databricks-sdk`. | Ficheros `.parquet` → Unity Catalog Volume `raw_telemetry` |
| `databricks/` | Analítica y MLOps (nube) | Pipeline Medallion en Delta Lake (`bronze/`, `silver/`, `gold/`), entrenamiento reproducible con MLflow (`mlops/`) y punto de entrada unificado para Serverless (`runner.py`). | Tablas Delta en Unity Catalog + modelo `orbital_anomaly_detector` |

---

## Estructura del repositorio

```text
.
├── docker-compose.yml             # Orquestación local (Kafka KRaft, Kafdrop, TimescaleDB y servicios)
├── ingestion/                     # Productor de telemetría cruda (kRPC y MockSource)
├── etl/                           # Procesamiento físico derivado en tiempo real
├── storage/                       # Persistencia transaccional en TimescaleDB
├── lakehouse_exporter/            # Puente desacoplado Kafka -> Parquet -> Unity Catalog Volume
├── databricks/
│   ├── runner.py                  # Despachador unificado para tareas Databricks Serverless
│   ├── common/                    # Configuración Unity Catalog y constantes físicas
│   ├── bronze/                    # Ingesta incremental Auto Loader (cloudFiles)
│   ├── silver/                    # Limpieza física, MERGE idempotente y saneamiento de staging
│   ├── gold/                      # Feature tables causales y KPIs de misión
│   └── mlops/                     # Entrenamiento IsolationForest + registro en MLflow UC
└── tests/                         # Pruebas unitarias y de contratos (exporter y capa Databricks)
```

---

## Puesta en marcha rápida

### 1. Configurar variables de entorno

Crea un archivo `.env` en la raíz del proyecto con tus credenciales de Databricks (este archivo está ignorado por `.gitignore` y nunca se sube al repositorio):

```dotenv
DATABRICKS_HOST=https://<workspace-id>.cloud.databricks.com
DATABRICKS_TOKEN=dapi_replace_with_personal_access_token
DATABRICKS_CATALOG=workspace
DATABRICKS_SCHEMA=aiops_orbital
DATABRICKS_VOLUME_PATH=/Volumes/workspace/aiops_orbital/raw_telemetry
DATABRICKS_CHECKPOINT_VOLUME_PATH=/Volumes/workspace/aiops_orbital/checkpoints
DATABRICKS_MLFLOW_EXPERIMENT=/Shared/aiops_orbital_anomaly_detection
```

> **Modo 100 % offline:** si dejas `DATABRICKS_HOST` y `DATABRICKS_TOKEN` vacíos (o `EXPORTER_ENABLED=false`), toda la capa de velocidad funciona sin conexión y `lakehouse_exporter` conserva los micro-lotes Parquet en su *spool* local hasta que recuperes la conectividad.

### 2. Levantar la pila local en Docker Compose

```bash
docker compose up -d --build
```

Servicios locales disponibles:
- **Kafdrop (inspección de topics Kafka):** `http://localhost:9000`
- **TimescaleDB:** `localhost:5432` (base de datos `orbital_db`, hypertable `telemetry_history`)

Para detener la generación local al terminar una sesión de pruebas:

```bash
docker compose stop
```

### 3. Ejecutar el pipeline Medallion y MLOps en Databricks Serverless

En tu workspace de Databricks (Unity Catalog), crea el esquema y los Volumes `raw_telemetry` y `checkpoints`, sube la carpeta `databricks/` al Workspace y configura un **Job Serverless manual** (sin programación periódica para mantener coste cero en reposo) con cuatro tareas encadenadas sobre `databricks/runner.py`:

1. `bronze_ingest`: `--stage bronze --catalog workspace --schema aiops_orbital`
2. `silver_clean`: `--stage silver --catalog workspace --schema aiops_orbital`
3. `gold_features`: `--stage gold --catalog workspace --schema aiops_orbital`
4. `mlops_train`: `--stage mlops --catalog workspace --schema aiops_orbital`

Para inspeccionar datos en **Catalog Explorer (`Sample Data`)**, utiliza un **Serverless SQL Warehouse `2X-Small`** con apagado automático mínimo (5 minutos).

---

## Verificación y pruebas

- **Contratos y física:** modelos Pydantic (`RawTelemetryEvent`, `ProcessedTelemetryEvent`), SQLModel (`TelemetryRecord`) y esquema explícito PyArrow validados antes de emitir o persistir.
- **Pruebas automatizadas:**

```bash
pytest tests/
```
