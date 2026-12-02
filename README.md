# AIOps Orbital Telemetry Lakehouse

[![CI](https://github.com/alvvos/Orbital-Telemetry-Lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/alvvos/Orbital-Telemetry-Lakehouse/actions/workflows/ci.yml)
![Architecture](https://img.shields.io/badge/Architecture-Lambda%20%2B%20Medallion-2563eb?style=flat-square)
![Python](https://img.shields.io/badge/Python-3.11-3776ab?style=flat-square&logo=python&logoColor=white)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-KRaft-231f20?style=flat-square&logo=apachekafka&logoColor=white)
![Parquet](https://img.shields.io/badge/Apache%20Parquet-PyArrow-009688?style=flat-square)
![Databricks](https://img.shields.io/badge/Databricks-Serverless%20%2B%20Delta%20Lake-ff3621?style=flat-square&logo=databricks&logoColor=white)
![MLflow](https://img.shields.io/badge/MLflow-Unity%20Catalog-0194e2?style=flat-square&logo=mlflow&logoColor=white)

Plataforma modular de telemetría aeroespacial, centro de control 3D en tiempo real, analítica multivuelo y MLOps desarrollada para **AIOps Orbital** (TFG — Doble Grado en Matemáticas e Ingeniería del Software).

El sistema implementa una **arquitectura Lambda** con un **`mission_id` unificado desde origen** que desacopla de forma estricta dos planos de ejecución:

1. **Capa de velocidad local (Docker Compose — 100 % offline):** captura telemetría de vuelo desde **Kerbal Space Program (`kRPC`)** o desde un generador físico sintético (`MockSource`) asignando un único `mission_id` en origen, calcula magnitudes aeroespaciales derivadas en tiempo real (`etl`) sobre **Apache Kafka (KRaft)** y ofrece un **centro de control web MPA SSR (`frontend`)** con cabina orbital 3D (Three.js), envolvente física 3D y cortes de aislamiento PCA 2D (Plotly), histórico administrable y control HTTP (`start`/`stop`) sobre `ingestion`.
2. **Capa analítica Lakehouse y MLOps (Databricks Serverless + Unity Catalog):** un puente desacoplado (`lakehouse_exporter`) consume desde Kafka preservando el `mission_id` de origen, serializa micro-lotes en **Apache Parquet** y los sube al Unity Catalog Volume `processed_telemetry` con degradación controlada a *spool* local y *backoff* exponencial. Sobre esos lotes se ejecuta un pipeline **Medallion** en **Delta Lake** (**Bronze → Silver → Gold**) que alimenta el entrenamiento reproducible de `IsolationForest` y el registro de modelos en **MLflow Unity Catalog**.

---

## Arquitectura Lambda completa

```mermaid
flowchart LR
    subgraph SPEED["1. Capa de velocidad — Local Docker Compose (100% offline)"]
        direction TB
        KSP["KSP + kRPC"]
        MOCK["MockSource (ECI)"]
        ING["ingestion (10 Hz · mission_id + HTTP :8001)"]
        T_RAW[("Kafka KRaft: telemetria.raw")]
        ETL["etl (fisica derivada)"]
        T_PROC[("Kafka KRaft: telemetria.procesada")]

        KSP --> ING
        MOCK --> ING
        ING --> T_RAW
        T_RAW --> ETL
        ETL --> T_PROC
    end

    subgraph OPERACION["2A. Centro de control web — frontend MPA SSR (:8000)"]
        direction TB
        WEB["FastAPI + WebSocket + SQLite local"]
        VIS["Three.js 3D + Plotly 3D + Cortes PCA 2D"]
        CTRL["Orquestador (start/stop + simulador)"]
        WEB --> VIS
        CTRL --> WEB
    end

    subgraph PUENTE["2B. Puente local a nube (tolerante a fallos)"]
        direction TB
        EXP["exporter (Parquet / PyArrow)"]
        SPOOL[("Spool local (backoff exponencial)")]
        EXP <--> SPOOL
    end

    subgraph DATABRICKS["3. Databricks Serverless — Unity Catalog y Medallion"]
        direction LR
        VOL[("UC Volumes: processed_telemetry y checkpoints")]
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

    T_PROC --> WEB
    CTRL -->|"POST /control/start|stop"| ING
    CTRL -->|"simulador controlado"| T_RAW
    T_PROC --> EXP
    EXP -->|"databricks-sdk"| VOL
    MLOPS -.->|"REST UC / MLflow"| WEB
    GOLD -.->|"SQL Statement API"| WEB

    classDef local fill:#dbeafe,stroke:#2563eb,color:#0f172a
    classDef bridge fill:#fef3c7,stroke:#d97706,color:#0f172a
    classDef bronze fill:#fed7aa,stroke:#c2410c,color:#0f172a
    classDef silver fill:#e2e8f0,stroke:#475569,color:#0f172a
    classDef gold fill:#fef08a,stroke:#ca8a04,color:#0f172a
    classDef ml fill:#dcfce7,stroke:#15803d,color:#0f172a
    classDef ops fill:#f3e8ff,stroke:#7e22ce,color:#0f172a

    class KSP,MOCK,ING,T_RAW,ETL,T_PROC local
    class EXP,SPOOL bridge
    class VOL,MLOPS ml
    class BRONZE bronze
    class SILVER silver
    class GOLD,PRED gold
    class WEB,VIS,CTRL ops
```

---

## Flujo de datos Medallion y trazabilidad MLOps

El pipeline en `databricks/` transforma los micro-lotes Parquet en tablas Delta curadas, *features* estrictamente causales y modelos versionados con linaje completo hacia la versión Delta de los datos de entrada:

```mermaid
flowchart TB
    P["Micro-lotes Apache Parquet
    /Volumes/catalog/schema/processed_telemetry/mission_id=.../dt=.../"]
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
| `ingestion/` | Velocidad (local) | Extrae telemetría a 10 Hz desde `KRPCSource` o `MockSource` generando el `mission_id` canónico en origen y expone un micro servidor HTTP interno (`:8001`) para `start`/`stop`. | `RawTelemetryEvent` → topic `telemetria.raw` |
| `etl/` | Velocidad (local) | Valida contratos, propaga `mission_id` y calcula velocidad/aceleración vertical, caudal másico, $\Delta v$ de Tsiolkovsky, TWR local, energía orbital *vis-viva* y estrés térmico. | `ProcessedTelemetryEvent` → topic `telemetria.procesada` |
| `frontend/` | Operación y visualización (local) | Portal MPA SSR en FastAPI (Jinja2 + WebSocket + CSRF + CSP) con cabina orbital 3D (Three.js), envolvente 3D y cortes de aislamiento PCA 2D (Plotly), control de vuelos, histórico SQLite e inspección del Model Registry. | UI web en `http://localhost:8000` + control HTTP hacia `ingestion:8001` |
| `lakehouse_exporter/` | Puente local → nube | Consumidor independiente (`lakehouse_exporter_group`), serialización con esquema explícito `pyarrow.Schema` usando el `mission_id` de origen, *spool* offline y subida con *backoff* exponencial vía `databricks-sdk`. | Ficheros `.parquet` → Unity Catalog Volume `processed_telemetry` |
| `databricks/` | Analítica y MLOps (nube) | Pipeline Medallion en Delta Lake (`bronze/`, `silver/`, `gold/`), entrenamiento reproducible con MLflow (`mlops/`), notebook analítico y punto de entrada unificado para Serverless (`runner.py`). | Tablas Delta en Unity Catalog + modelo `orbital_anomaly_detector` |

---

## Estructura del repositorio

```text
.
├── .github/workflows/ci.yml       # Integración continua en GitHub Actions (Ruff + tests)
├── pyproject.toml                 # Configuración de lint (Ruff)
├── docker-compose.yml             # Orquestación local (kafka, kafdrop, ingestion, etl, exporter, frontend)
├── ingestion/                     # Productor de telemetría (kRPC, MockSource y control HTTP :8001)
├── etl/                           # Procesamiento físico derivado en tiempo real
├── frontend/                      # Centro de control MPA SSR (FastAPI, Three.js, Plotly, SQLite)
├── lakehouse_exporter/            # Puente desacoplado Kafka -> Parquet -> Unity Catalog Volume
├── databricks/
│   ├── runner.py                  # Despachador unificado para tareas Databricks Serverless
│   ├── common/                    # Configuración Unity Catalog y constantes físicas
│   ├── bronze/                    # Ingesta incremental Auto Loader (cloudFiles)
│   ├── silver/                    # Limpieza física, MERGE idempotente y saneamiento de staging
│   ├── gold/                      # Feature tables causales y KPIs de misión
│   ├── mlops/                     # Entrenamiento IsolationForest + registro en MLflow UC
│   └── notebooks/                 # Notebook de analítica de vuelo y rendimiento del modelo
└── tests/                         # Pruebas unitarias e integración (frontend, exporter y Databricks)
```

---

## Puesta en marcha rápida

### 1. Configurar variables de entorno

Crea un archivo `.env` a partir de `.env.example` con tus credenciales de Databricks (`.env` está ignorado por `.gitignore` y nunca se sube al repositorio):

```dotenv
DATABRICKS_HOST=https://<workspace-id>.cloud.databricks.com
DATABRICKS_TOKEN=dapi_replace_with_personal_access_token
DATABRICKS_CATALOG=workspace
DATABRICKS_SCHEMA=aiops_orbital
DATABRICKS_VOLUME_PATH=/Volumes/workspace/aiops_orbital/processed_telemetry
DATABRICKS_CHECKPOINT_VOLUME_PATH=/Volumes/workspace/aiops_orbital/checkpoints
DATABRICKS_MLFLOW_EXPERIMENT=/Shared/aiops_orbital_anomaly_detection
```

> **Modo 100 % offline:** si dejas `DATABRICKS_HOST` y `DATABRICKS_TOKEN` vacíos (o `EXPORTER_ENABLED=false`), toda la capa de velocidad y el frontend funcionan sin conexión y `lakehouse_exporter` conserva los micro-lotes Parquet en su *spool* local hasta recuperar la conectividad.

### 2. Levantar la pila local en Docker Compose

```bash
docker compose up -d --build
```

Servicios locales disponibles:
- **Centro de control web (`frontend`):** `http://localhost:8000`
- **Apache Kafka (KRaft):** `localhost:9092` (`telemetria.raw` y `telemetria.procesada`)
- **Kafdrop (inspección de topics Kafka):** `http://localhost:9000`

Para detener los servicios al terminar una sesión de pruebas:

```bash
docker compose stop
```

### 3. Ejecutar el pipeline Medallion y MLOps en Databricks Serverless

En tu workspace de Databricks (Unity Catalog), crea el esquema y los Volumes `processed_telemetry` y `checkpoints`, sube la carpeta `databricks/` al Workspace y configura un **Job Serverless manual** (coste cero en reposo) con cuatro tareas encadenadas sobre `databricks/runner.py`:

1. `bronze_ingest`: `--stage bronze --catalog workspace --schema aiops_orbital`
2. `silver_clean`: `--stage silver --catalog workspace --schema aiops_orbital`
3. `gold_features`: `--stage gold --catalog workspace --schema aiops_orbital`
4. `mlops_train`: `--stage mlops --catalog workspace --schema aiops_orbital`

Para inspeccionar datos en **Catalog Explorer (`Sample Data`)**, utiliza un **Serverless SQL Warehouse `2X-Small`** con apagado automático mínimo (5 minutos).

---

## Verificación, lint e integración continua

El repositorio incluye un flujo mínimo de CI en `.github/workflows/ci.yml` que ejecuta en cada `push` y `pull_request` sobre `main`:

```bash
ruff check .
PYTHONPATH=. python -m unittest discover -s tests -v
```
