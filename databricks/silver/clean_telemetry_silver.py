"""Limpieza, deduplicación y saneamiento físico de telemetría para la capa Silver Delta."""

from __future__ import annotations

import logging
from typing import Sequence

from pyspark.sql import Column, DataFrame, SparkSession, Window, functions as F

from databricks.common.config import LakehouseConfig
from databricks.common.physics import BODY_CONSTANTS, DEFAULT_BODY, G0

logger = logging.getLogger(__name__)

MAX_PHYSICAL_VERTICAL_ACCEL_MS2: float = 150.0
MAX_CONTINUOUS_DELTA_MET_S: float = 5.0
STAGE_MASS_DROP_RATIO_THRESHOLD: float = 0.10


def _is_finite(col_name: str) -> Column:
    """Comprueba que una columna numérica no sea nula, NaN ni infinita."""
    col = F.col(col_name)
    return col.isNotNull() & (~F.isnan(col)) & (F.abs(col) != F.lit(float("inf")))


def _build_mu_expression() -> Column:
    """Construye una expresión Spark SQL que resuelve el parámetro gravitacional mu por cuerpo."""
    default_mu = BODY_CONSTANTS[DEFAULT_BODY].mu
    expr: Column = F.lit(default_mu)
    for body_name, constants in BODY_CONSTANTS.items():
        expr = F.when(F.col("body_name") == F.lit(body_name), F.lit(constants.mu)).otherwise(expr)
    return expr


def transform_bronze_to_silver(bronze_df: DataFrame) -> DataFrame:
    """Aplica deduplicación, validación física estricta y filtrado de picos por staging/fase."""
    clean_base = bronze_df
    if "_rescued_data" in bronze_df.columns:
        clean_base = clean_base.filter(F.col("_rescued_data").isNull())

    dedup_window = Window.partitionBy("mission_id", "event_timestamp").orderBy(
        F.col("_ingested_at").desc()
    )
    deduped = (
        clean_base.withColumn("_dedup_rn", F.row_number().over(dedup_window))
        .filter(F.col("_dedup_rn") == 1)
        .drop("_dedup_rn")
    )

    valid_physics = (
        F.col("mission_id").isNotNull()
        & F.col("event_timestamp").isNotNull()
        & F.col("vessel_status").isNotNull()
        & F.col("body_name").isNotNull()
        & _is_finite("mission_time")
        & (F.col("mission_time") >= 0.0)
        & _is_finite("pitch")
        & _is_finite("heading")
        & F.col("heading").between(0.0, 360.0)
        & _is_finite("roll")
        & _is_finite("angle_of_attack")
        & _is_finite("latitude")
        & F.col("latitude").between(-90.0, 90.0)
        & _is_finite("longitude")
        & F.col("longitude").between(-180.0, 180.0)
        & _is_finite("altitude_asl")
        & _is_finite("altitude_agl")
        & (F.col("altitude_agl") >= 0.0)
        & _is_finite("position_eci_x")
        & _is_finite("position_eci_y")
        & _is_finite("position_eci_z")
        & _is_finite("velocity_eci_x")
        & _is_finite("velocity_eci_y")
        & _is_finite("velocity_eci_z")
        & _is_finite("surface_speed")
        & (F.col("surface_speed") >= 0.0)
        & _is_finite("orbital_speed")
        & (F.col("orbital_speed") >= 0.0)
        & _is_finite("apoapsis")
        & _is_finite("periapsis")
        & _is_finite("eccentricity")
        & (F.col("eccentricity") >= 0.0)
        & _is_finite("inclination")
        & _is_finite("semi_major_axis")
        & _is_finite("true_anomaly")
        & _is_finite("time_to_apoapsis")
        & F.col("stage").isNotNull()
        & (F.col("stage") >= 0)
        & _is_finite("total_mass")
        & _is_finite("dry_mass")
        & (F.col("dry_mass") > 0.0)
        & (F.col("total_mass") >= F.col("dry_mass"))
        & _is_finite("thrust")
        & (F.col("thrust") >= 0.0)
        & _is_finite("available_thrust")
        & (F.col("available_thrust") >= 0.0)
        & _is_finite("specific_impulse")
        & (F.col("specific_impulse") >= 0.0)
        & _is_finite("throttle")
        & F.col("throttle").between(0.0, 1.0)
        & _is_finite("g_force")
        & _is_finite("dynamic_pressure")
        & (F.col("dynamic_pressure") >= 0.0)
        & _is_finite("mach")
        & (F.col("mach") >= 0.0)
        & _is_finite("cockpit_temp")
        & (F.col("cockpit_temp") > 0.0)
        & _is_finite("cockpit_max_temp")
        & (F.col("cockpit_max_temp") > 0.0)
        & _is_finite("liquid_fuel_pct")
        & F.col("liquid_fuel_pct").between(0.0, 100.0)
        & _is_finite("electric_charge_pct")
        & F.col("electric_charge_pct").between(0.0, 100.0)
        & _is_finite("vertical_speed")
        & _is_finite("vertical_acceleration")
        & _is_finite("mass_flow_rate")
        & (F.col("mass_flow_rate") >= 0.0)
        & _is_finite("stage_delta_v")
        & (F.col("stage_delta_v") >= 0.0)
        & _is_finite("twr")
        & (F.col("twr") >= 0.0)
        & _is_finite("specific_orbital_energy")
        & _is_finite("thermal_stress_index")
        & (F.col("thermal_stress_index") >= 0.0)
    )

    validated = deduped.filter(valid_physics)

    mission_window = Window.partitionBy("mission_id").orderBy(
        F.col("mission_time").asc(), F.col("event_timestamp").asc()
    )

    with_lags = (
        validated.withColumn("_prev_met", F.lag("mission_time").over(mission_window))
        .withColumn("_prev_stage", F.lag("stage").over(mission_window))
        .withColumn("_prev_status", F.lag("vessel_status").over(mission_window))
        .withColumn("_prev_mass", F.lag("total_mass").over(mission_window))
        .withColumn("delta_met", F.col("mission_time") - F.col("_prev_met"))
    )

    sudden_mass_drop = (
        F.col("_prev_mass").isNotNull()
        & (F.col("_prev_mass") > 0.0)
        & (F.col("delta_met") > 0.0)
        & (F.col("delta_met") < 1.0)
        & (((F.col("_prev_mass") - F.col("total_mass")) / F.col("_prev_mass")) > STAGE_MASS_DROP_RATIO_THRESHOLD)
    )

    is_stage_transition = (
        (F.col("_prev_stage").isNotNull() & (F.col("stage") != F.col("_prev_stage")))
        | sudden_mass_drop
    )
    is_phase_transition = F.col("_prev_status").isNotNull() & (
        F.col("vessel_status") != F.col("_prev_status")
    )
    is_met_discontinuity = F.col("delta_met").isNotNull() & (
        (F.col("delta_met") <= 0.0) | (F.col("delta_met") > MAX_CONTINUOUS_DELTA_MET_S)
    )
    is_derivative_spike = (
        is_stage_transition
        | is_phase_transition
        | is_met_discontinuity
        | (F.abs(F.col("vertical_acceleration")) > F.lit(MAX_PHYSICAL_VERTICAL_ACCEL_MS2))
    )

    theoretical_mass_flow = F.when(
        (F.col("thrust") > 0.0) & (F.col("specific_impulse") > 0.0),
        F.col("thrust") / (F.col("specific_impulse") * F.lit(G0)),
    ).otherwise(F.lit(0.0))

    eci_radius_m = F.sqrt(
        F.pow(F.col("position_eci_x"), 2)
        + F.pow(F.col("position_eci_y"), 2)
        + F.pow(F.col("position_eci_z"), 2)
    )
    eci_speed_ms = F.sqrt(
        F.pow(F.col("velocity_eci_x"), 2)
        + F.pow(F.col("velocity_eci_y"), 2)
        + F.pow(F.col("velocity_eci_z"), 2)
    )
    mu_expr = _build_mu_expression()
    recomputed_energy = F.when(
        eci_radius_m > 0.0,
        (F.lit(0.5) * F.pow(eci_speed_ms, 2)) - (mu_expr / eci_radius_m),
    )

    result = (
        with_lags.withColumn("is_stage_transition", is_stage_transition)
        .withColumn("is_phase_transition", is_phase_transition)
        .withColumn("is_met_discontinuity", is_met_discontinuity)
        .withColumn("is_derivative_spike", is_derivative_spike)
        .withColumn(
            "vertical_acceleration_clean",
            F.when(F.col("is_derivative_spike"), F.lit(None).cast("double")).otherwise(
                F.col("vertical_acceleration")
            ),
        )
        .withColumn(
            "mass_flow_rate_clean",
            F.when(F.col("is_stage_transition") | F.col("is_met_discontinuity"), theoretical_mass_flow)
            .otherwise(F.col("mass_flow_rate")),
        )
        .withColumn("eci_radius_m", eci_radius_m)
        .withColumn("eci_speed_ms", eci_speed_ms)
        .withColumn(
            "vis_viva_residual",
            F.abs(F.col("specific_orbital_energy") - recomputed_energy),
        )
        .withColumn("_silver_updated_at", F.current_timestamp())
        .drop("_prev_met", "_prev_stage", "_prev_status", "_prev_mass", "_rescued_data")
    )

    return result


def run_silver_pipeline(spark: SparkSession, config: LakehouseConfig) -> None:
    """Ejecuta la transformación Bronze -> Silver con MERGE idempotente en Delta Lake."""
    bronze_df = spark.table(config.bronze_table)
    silver_df = transform_bronze_to_silver(bronze_df)

    if not spark.catalog.tableExists(config.silver_table):
        (
            silver_df.write.format("delta")
            .mode("overwrite")
            .clusterBy("mission_id", "event_timestamp")
            .saveAsTable(config.silver_table)
        )
        logger.info("Tabla Silver inicializada en %s.", config.silver_table)
        return

    silver_df.createOrReplaceTempView("_silver_staging_updates")
    spark.sql(
        f"""
        MERGE INTO {config.silver_table} AS target
        USING _silver_staging_updates AS source
        ON target.mission_id = source.mission_id
           AND target.event_timestamp = source.event_timestamp
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )
    logger.info("MERGE idempotente Silver completado en %s.", config.silver_table)


def main(argv: Sequence[str] | None = None) -> None:
    """Punto de entrada para ejecución como Python Script Task en Databricks Serverless."""
    logging.basicConfig(level=logging.INFO)
    config = LakehouseConfig.from_args_and_env(argv)
    spark = SparkSession.builder.appName("aiops_orbital_silver").getOrCreate()
    run_silver_pipeline(spark, config)


if __name__ == "__main__":
    main()
