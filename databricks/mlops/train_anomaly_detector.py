"""Entrenamiento reproducible de detección de anomalías orbitales con IsolationForest y MLflow."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any, Sequence

import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest
from sklearn.impute import SimpleImputer
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

from databricks.common.config import LakehouseConfig

logger = logging.getLogger(__name__)

ANOMALY_FEATURE_COLUMNS: tuple[str, ...] = (
    "specific_orbital_energy_mean",
    "specific_orbital_energy_ma_15s",
    "specific_orbital_energy_std_15s",
    "specific_orbital_energy_delta_5s",
    "vertical_speed_mean",
    "vertical_speed_ma_15s",
    "vertical_acceleration_smooth_mean",
    "mass_flow_rate_smooth_mean",
    "orbital_speed_mean",
    "altitude_asl_max",
    "g_force_mean",
    "mach_max",
    "dynamic_pressure_mean",
    "dynamic_pressure_max",
    "thermal_stress_mean",
    "thermal_stress_max",
    "thermal_stress_delta_5s",
    "thermal_to_q_ratio",
    "cockpit_temp_margin_min",
    "twr_mean",
    "stage_delta_v_min",
    "throttle_mean",
    "liquid_fuel_pct_end",
    "electric_charge_pct_min",
    "angle_of_attack_abs_mean",
    "pitch_mean",
    "eccentricity_end",
    "has_staging_event",
)


@dataclass(frozen=True)
class TrainingHyperparameters:
    """Hiperparámetros reproducibles del detector no supervisado de anomalías."""

    n_estimators: int = 200
    contamination: float = 0.05
    max_samples: str = "auto"
    random_state: int = 42
    test_ratio: float = 0.2


def split_train_test_causally(
    frame: pd.DataFrame, test_ratio: float = 0.2
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Divide vuelos de forma causal cronológica por mission_id o por ventana sin fuga futura."""
    if len(frame) < 2:
        raise ValueError("Se requieren al menos 2 ventanas en Gold para dividir train y test.")

    if "window_start_ts" in frame.columns:
        mission_order = (
            frame.groupby("mission_id", as_index=False)["window_start_ts"]
            .min()
            .sort_values(["window_start_ts", "mission_id"])["mission_id"]
            .tolist()
        )
    else:
        mission_order = sorted(frame["mission_id"].drop_duplicates().tolist())

    ordered = frame.sort_values(["mission_id", "window_index"]).reset_index(drop=True)

    if len(mission_order) >= 2:
        split_idx = max(1, int(len(mission_order) * (1.0 - test_ratio)))
        if split_idx >= len(mission_order):
            split_idx = len(mission_order) - 1
        train_missions = set(mission_order[:split_idx])
        train_df = ordered[ordered["mission_id"].isin(train_missions)].reset_index(drop=True)
        test_df = ordered[~ordered["mission_id"].isin(train_missions)].reset_index(drop=True)
        return train_df, test_df

    split_row = max(1, int(len(ordered) * (1.0 - test_ratio)))
    if split_row >= len(ordered):
        split_row = len(ordered) - 1
    return (
        ordered.iloc[:split_row].reset_index(drop=True),
        ordered.iloc[split_row:].reset_index(drop=True),
    )


def build_anomaly_pipeline(params: TrainingHyperparameters) -> Pipeline:
    """Construye el pipeline sklearn imputación -> estandarización -> IsolationForest."""
    return Pipeline(
        steps=[
            ("imputer", SimpleImputer(strategy="median")),
            ("scaler", StandardScaler()),
            (
                "detector",
                IsolationForest(
                    n_estimators=params.n_estimators,
                    contamination=params.contamination,
                    max_samples=params.max_samples,
                    random_state=params.random_state,
                    n_jobs=-1,
                ),
            ),
        ]
    )


def evaluate_anomaly_scores(
    pipeline: Pipeline, train_x: pd.DataFrame, test_x: pd.DataFrame
) -> dict[str, float]:
    """Calcula métricas estadísticas reproducibles de tasas de anomalía y cuantiles de score."""
    train_preds = pipeline.predict(train_x)
    test_preds = pipeline.predict(test_x)
    test_scores = pipeline.decision_function(test_x)

    return {
        "train_anomaly_rate": float(np.mean(train_preds == -1)),
        "test_anomaly_rate": float(np.mean(test_preds == -1)),
        "test_score_p01": float(np.percentile(test_scores, 1)),
        "test_score_p05": float(np.percentile(test_scores, 5)),
        "test_score_p50": float(np.percentile(test_scores, 50)),
        "test_score_p95": float(np.percentile(test_scores, 95)),
        "train_windows": float(len(train_x)),
        "test_windows": float(len(test_x)),
    }


def _read_delta_table_version(spark: Any, table_name: str) -> int:
    """Obtiene la última versión transaccional Delta para garantizar linaje reproducible."""
    history_rows = spark.sql(f"DESCRIBE HISTORY {table_name} LIMIT 1").collect()
    if not history_rows:
        return -1
    return int(history_rows[0]["version"])


def run_training_job(
    spark: Any,
    config: LakehouseConfig,
    params: TrainingHyperparameters | None = None,
) -> dict[str, float]:
    """Entrena el detector sobre Gold, registra el experimento en MLflow y guarda predicciones."""
    import mlflow
    import mlflow.sklearn
    from mlflow.models import infer_signature

    hyperparams = params or TrainingHyperparameters()
    delta_version = _read_delta_table_version(spark, config.gold_features_table)
    gold_pdf = spark.table(config.gold_features_table).toPandas()

    missing_cols = [col for col in ANOMALY_FEATURE_COLUMNS if col not in gold_pdf.columns]
    if missing_cols:
        raise ValueError(f"Faltan columnas requeridas en Gold: {missing_cols}")

    train_df, test_df = split_train_test_causally(gold_pdf, test_ratio=hyperparams.test_ratio)
    train_x = train_df.loc[:, list(ANOMALY_FEATURE_COLUMNS)].astype(float)
    test_x = test_df.loc[:, list(ANOMALY_FEATURE_COLUMNS)].astype(float)

    pipeline = build_anomaly_pipeline(hyperparams)
    pipeline.fit(train_x)
    metrics = evaluate_anomaly_scores(pipeline, train_x, test_x)
    metrics["distinct_missions"] = float(gold_pdf["mission_id"].nunique())

    mlflow.set_tracking_uri("databricks")
    mlflow.set_registry_uri("databricks-uc")
    mlflow.set_experiment(config.mlflow_experiment_name)

    input_example = train_x.head(5)
    signature = infer_signature(input_example, pipeline.predict(input_example))

    with mlflow.start_run(run_name="isolation_forest_orbital_anomalies") as active_run:
        mlflow.log_params(
            {
                "n_estimators": hyperparams.n_estimators,
                "contamination": hyperparams.contamination,
                "max_samples": hyperparams.max_samples,
                "random_state": hyperparams.random_state,
                "test_ratio": hyperparams.test_ratio,
                "gold_table": config.gold_features_table,
                "gold_delta_version": delta_version,
                "feature_count": len(ANOMALY_FEATURE_COLUMNS),
            }
        )
        mlflow.log_metrics(metrics)
        mlflow.sklearn.log_model(
            sk_model=pipeline,
            artifact_path="model",
            signature=signature,
            input_example=input_example,
            registered_model_name=config.registered_model_name,
        )
        run_id = active_run.info.run_id

    full_x = gold_pdf.loc[:, list(ANOMALY_FEATURE_COLUMNS)].astype(float)
    scored_pdf = gold_pdf[
        [
            "mission_id",
            "window_index",
            "window_start_met",
            "window_end_met",
            "window_start_ts",
            "window_end_ts",
            "dominant_vessel_status",
        ]
    ].copy()
    scored_pdf["anomaly_score"] = pipeline.decision_function(full_x).astype(float)
    scored_pdf["is_anomaly"] = (pipeline.predict(full_x) == -1).astype(bool)
    scored_pdf["mlflow_run_id"] = run_id
    scored_pdf["gold_delta_version"] = int(delta_version)

    spark_predictions = spark.createDataFrame(scored_pdf)
    (
        spark_predictions.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(config.gold_predictions_table)
    )
    logger.info(
        "Entrenamiento MLflow (%s) y predicciones completados en %s.",
        run_id,
        config.gold_predictions_table,
    )
    return metrics


def main(argv: Sequence[str] | None = None) -> None:
    """Punto de entrada para ejecución como Python Script Task en Databricks Serverless."""
    logging.basicConfig(level=logging.INFO)
    from pyspark.sql import SparkSession

    config = LakehouseConfig.from_args_and_env(argv)
    spark = SparkSession.builder.appName("aiops_orbital_mlops").getOrCreate()
    run_training_job(spark, config)


if __name__ == "__main__":
    main()
