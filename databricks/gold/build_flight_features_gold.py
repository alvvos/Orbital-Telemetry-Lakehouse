"""Construcción de tablas analíticas y feature tables Gold sin fuga de datos temporal."""

from __future__ import annotations

import logging
from typing import Sequence

from pyspark.sql import DataFrame, SparkSession, Window, functions as F

from databricks.common.config import LakehouseConfig

logger = logging.getLogger(__name__)

CAUSAL_MOVING_WINDOW_BUCKETS: int = 2


def build_window_features(silver_df: DataFrame, window_seconds: float = 5.0) -> DataFrame:
    """Agrega la telemetría Silver en ventanas fijas y calcula medias móviles causales."""
    bucketed = silver_df.withColumn(
        "window_index", F.floor(F.col("mission_time") / F.lit(window_seconds)).cast("long")
    )

    aggregated = bucketed.groupBy("mission_id", "window_index").agg(
        (F.col("window_index") * F.lit(window_seconds)).alias("window_start_met"),
        ((F.col("window_index") + F.lit(1)) * F.lit(window_seconds)).alias("window_end_met"),
        F.min("event_timestamp").alias("window_start_ts"),
        F.max("event_timestamp").alias("window_end_ts"),
        F.first("body_name", ignorenulls=True).alias("body_name"),
        F.max_by("vessel_status", "mission_time").alias("dominant_vessel_status"),
        F.avg("specific_orbital_energy").alias("specific_orbital_energy_mean"),
        F.avg("vertical_speed").alias("vertical_speed_mean"),
        F.avg("vertical_acceleration_clean").alias("vertical_acceleration_smooth_mean"),
        F.avg("mass_flow_rate_clean").alias("mass_flow_rate_smooth_mean"),
        F.avg("orbital_speed").alias("orbital_speed_mean"),
        F.max("altitude_asl").alias("altitude_asl_max"),
        F.avg("eci_radius_m").alias("eci_radius_mean"),
        F.avg("g_force").alias("g_force_mean"),
        F.max("mach").alias("mach_max"),
        F.avg("dynamic_pressure").alias("dynamic_pressure_mean"),
        F.max("dynamic_pressure").alias("dynamic_pressure_max"),
        F.avg("thermal_stress_index").alias("thermal_stress_mean"),
        F.max("thermal_stress_index").alias("thermal_stress_max"),
        F.min(F.col("cockpit_max_temp") - F.col("cockpit_temp")).alias("cockpit_temp_margin_min"),
        F.avg("twr").alias("twr_mean"),
        F.min("stage_delta_v").alias("stage_delta_v_min"),
        F.avg("throttle").alias("throttle_mean"),
        F.max_by("liquid_fuel_pct", "mission_time").alias("liquid_fuel_pct_end"),
        F.min("electric_charge_pct").alias("electric_charge_pct_min"),
        F.avg(F.abs(F.col("angle_of_attack"))).alias("angle_of_attack_abs_mean"),
        F.avg("pitch").alias("pitch_mean"),
        F.max_by("eccentricity", "mission_time").alias("eccentricity_end"),
        F.max_by("apoapsis", "mission_time").alias("apoapsis_end"),
        F.max_by("periapsis", "mission_time").alias("periapsis_end"),
        F.min("stage").alias("stage_min"),
        F.max("stage").alias("stage_max"),
        F.max(F.col("is_stage_transition").cast("int")).alias("has_staging_event"),
        F.avg("vis_viva_residual").alias("vis_viva_residual_mean"),
        F.count(F.lit(1)).alias("sample_count"),
    )

    causal_order = Window.partitionBy("mission_id").orderBy(F.col("window_index").asc())
    causal_ma_window = causal_order.rowsBetween(-CAUSAL_MOVING_WINDOW_BUCKETS, 0)

    enriched = (
        aggregated.withColumn(
            "specific_orbital_energy_ma_15s",
            F.avg("specific_orbital_energy_mean").over(causal_ma_window),
        )
        .withColumn(
            "specific_orbital_energy_std_15s",
            F.coalesce(
                F.stddev_samp("specific_orbital_energy_mean").over(causal_ma_window),
                F.lit(0.0),
            ),
        )
        .withColumn(
            "specific_orbital_energy_delta_5s",
            F.coalesce(
                F.col("specific_orbital_energy_mean")
                - F.lag("specific_orbital_energy_mean", 1).over(causal_order),
                F.lit(0.0),
            ),
        )
        .withColumn(
            "vertical_speed_ma_15s",
            F.avg("vertical_speed_mean").over(causal_ma_window),
        )
        .withColumn(
            "thermal_stress_delta_5s",
            F.coalesce(
                F.col("thermal_stress_mean") - F.lag("thermal_stress_mean", 1).over(causal_order),
                F.lit(0.0),
            ),
        )
        .withColumn(
            "thermal_to_q_ratio",
            F.col("thermal_stress_mean") / (F.col("dynamic_pressure_mean") + F.lit(1.0)),
        )
        .withColumn("_gold_updated_at", F.current_timestamp())
    )

    return enriched


def build_mission_summary(silver_df: DataFrame) -> DataFrame:
    """Genera indicadores ejecutivos agregados por cada vuelo registrado."""
    return (
        silver_df.groupBy("mission_id")
        .agg(
            F.first("body_name", ignorenulls=True).alias("body_name"),
            F.min("event_timestamp").alias("mission_start_ts"),
            F.max("event_timestamp").alias("mission_end_ts"),
            F.max("mission_time").alias("duration_met_s"),
            F.max("altitude_asl").alias("max_altitude_asl_m"),
            F.max("dynamic_pressure").alias("max_dynamic_pressure_pa"),
            F.max("thermal_stress_index").alias("max_thermal_stress_index"),
            F.max("g_force").alias("max_g_force"),
            F.min("liquid_fuel_pct").alias("min_liquid_fuel_pct"),
            F.max_by("specific_orbital_energy", "mission_time").alias(
                "final_specific_orbital_energy"
            ),
            F.max(F.when(F.col("vessel_status") == F.lit("ORBITING"), 1).otherwise(0))
            .cast("boolean")
            .alias("reached_orbit"),
            F.count(F.lit(1)).alias("total_samples"),
        )
        .withColumn("_gold_updated_at", F.current_timestamp())
    )


def run_gold_pipeline(spark: SparkSession, config: LakehouseConfig) -> None:
    """Materializa las tablas Gold de características y resumen de misión en Delta Lake."""
    silver_df = spark.table(config.silver_table)
    features_df = build_window_features(silver_df, window_seconds=config.window_seconds)
    summary_df = build_mission_summary(silver_df)

    (
        features_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(config.gold_features_table)
    )
    (
        summary_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(config.gold_mission_summary_table)
    )
    logger.info(
        "Tablas Gold actualizadas: %s y %s.",
        config.gold_features_table,
        config.gold_mission_summary_table,
    )


def main(argv: Sequence[str] | None = None) -> None:
    """Punto de entrada para ejecución como Python Script Task en Databricks Serverless."""
    logging.basicConfig(level=logging.INFO)
    config = LakehouseConfig.from_args_and_env(argv)
    spark = SparkSession.builder.appName("aiops_orbital_gold").getOrCreate()
    run_gold_pipeline(spark, config)


if __name__ == "__main__":
    main()
