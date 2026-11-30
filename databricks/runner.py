"""Punto de entrada unificado para ejecutar etapas Medallion y MLOps en Databricks Serverless."""

from __future__ import annotations

import argparse
import inspect
import sys
from pathlib import Path
from typing import Callable, Sequence


def _resolve_package_dir() -> Path:
    """Resuelve el directorio del paquete databricks incluso bajo exec() sin __file__."""
    raw_file = globals().get("__file__")
    if isinstance(raw_file, str) and raw_file:
        return Path(raw_file).resolve().parent
    return Path(inspect.getfile(_resolve_package_dir)).resolve().parent


def _configure_databricks_namespace() -> None:
    """Asegura coexistencia entre el paquete local databricks y databricks-sdk en site-packages."""
    package_dir = _resolve_package_dir()
    project_root = package_dir.parent
    if str(project_root) not in sys.path:
        sys.path.insert(0, str(project_root))

    import databricks as databricks_pkg

    if hasattr(databricks_pkg, "__path__"):
        current_paths = list(databricks_pkg.__path__)
        if str(package_dir) not in current_paths:
            databricks_pkg.__path__.append(str(package_dir))


def _resolve_stage_entrypoint(stage: str) -> Callable[[Sequence[str] | None], None]:
    """Devuelve la función main correspondiente a la etapa solicitada."""
    _configure_databricks_namespace()

    if stage == "bronze":
        from databricks.bronze.ingest_telemetry_bronze import main as bronze_main

        return bronze_main
    if stage == "silver":
        from databricks.silver.clean_telemetry_silver import main as silver_main

        return silver_main
    if stage == "gold":
        from databricks.gold.build_flight_features_gold import main as gold_main

        return gold_main
    if stage == "mlops":
        from databricks.mlops.train_anomaly_detector import main as mlops_main

        return mlops_main

    raise ValueError(f"Etapa desconocida: '{stage}'. Valores válidos: bronze, silver, gold, mlops.")


def main(argv: Sequence[str] | None = None) -> None:
    """Despacha la ejecución hacia la etapa Bronze, Silver, Gold o MLOps."""
    parser = argparse.ArgumentParser(
        description="Ejecutor unificado del pipeline Medallion y MLOps en Databricks Serverless."
    )
    parser.add_argument(
        "--stage",
        required=True,
        choices=("bronze", "silver", "gold", "mlops"),
    )
    parsed, remaining = parser.parse_known_args(list(argv) if argv is not None else None)
    entrypoint = _resolve_stage_entrypoint(parsed.stage)
    entrypoint(remaining)


if __name__ == "__main__":
    main()
