"""Ingesta incremental Bronze desde Unity Catalog Volume mediante Auto Loader (cloudFiles)."""

from __future__ import annotations

import logging
from typing import Sequence

from pyspark.sql import DataFrame, SparkSession, functions as F

from databricks.common.config import LakehouseConfig

logger = logging.getLogger(__name__)


def enrich_bronze_metadata(stream_df: DataFrame) -> DataFrame:
    """Añade columnas inmutables de linaje de ingesta preservando el esquema crudo Parquet."""
    extracted_mission = F.regexp_extract(
        F.col("_metadata.file_path"), r"mission_id=([^/]+)", 1
    )
    resolved_mission = F.when(
        F.col("mission_id").isNotNull() & (F.length(F.trim(F.col("mission_id"))) > 0),
        F.col("mission_id"),
    ).otherwise(
        F.when(F.length(extracted_mission) > 0, extracted_mission).otherwise(
            F.lit("unknown_mission")
        )
    )

    return (
        stream_df.withColumn("mission_id", resolved_mission)
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )


def run_bronze_ingestion(spark: SparkSession, config: LakehouseConfig) -> None:
    """Ejecuta un micro-lote incremental availableNow con Auto Loader hacia la tabla Bronze."""
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {config.full_schema}")

    raw_stream = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .option("cloudFiles.schemaLocation", config.bronze_schema_location)
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("cloudFiles.rescuedDataColumn", "_rescued_data")
        .option("recursiveFileLookup", "true")
        .option("pathGlobFilter", "*.parquet")
        .load(config.volume_path)
    )

    enriched_stream = enrich_bronze_metadata(raw_stream)

    query = (
        enriched_stream.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", config.bronze_checkpoint_location)
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .toTable(config.bronze_table)
    )
    query.awaitTermination()
    logger.info("Ingesta incremental Bronze completada en %s.", config.bronze_table)


def main(argv: Sequence[str] | None = None) -> None:
    """Punto de entrada para ejecución como Python Script Task en Databricks Serverless."""
    logging.basicConfig(level=logging.INFO)
    config = LakehouseConfig.from_args_and_env(argv)
    spark = SparkSession.builder.appName("aiops_orbital_bronze").getOrCreate()
    run_bronze_ingestion(spark, config)


if __name__ == "__main__":
    main()
