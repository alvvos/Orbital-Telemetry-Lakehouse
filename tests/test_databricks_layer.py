"""Pruebas unitarias de configuración Lakehouse, física orbital y coherencia de contratos."""

from __future__ import annotations

import ast
import importlib.util
import math
import unittest
from pathlib import Path

from databricks.common.config import LakehouseConfig
from databricks.common.physics import (
    BODY_CONSTANTS,
    compute_specific_orbital_energy,
    compute_theoretical_mass_flow,
    compute_tsiolkovsky_delta_v,
)

HAS_SKLEARN_AND_PANDAS = (
    importlib.util.find_spec("sklearn") is not None
    and importlib.util.find_spec("pandas") is not None
)


class TestDatabricksConfigAndPhysics(unittest.TestCase):
    """Valida parametrización Unity Catalog y consistencia astrofísica."""

    def test_lakehouse_config_builds_three_level_uc_names(self) -> None:
        """Comprueba nombres de tres niveles y rutas de checkpoints en Unity Catalog Volume."""
        config = LakehouseConfig.from_args_and_env(
            [
                "--catalog",
                "workspace",
                "--schema",
                "aiops_orbital",
                "--volume-path",
                "/Volumes/workspace/aiops_orbital/processed_telemetry/",
                "--checkpoint-volume-path",
                "/Volumes/workspace/aiops_orbital/checkpoints/",
            ]
        )
        self.assertEqual(config.bronze_table, "workspace.aiops_orbital.bronze_telemetry")
        self.assertEqual(config.silver_table, "workspace.aiops_orbital.silver_telemetry")
        self.assertEqual(
            config.gold_features_table, "workspace.aiops_orbital.gold_flight_window_features"
        )
        self.assertEqual(
            config.registered_model_name, "workspace.aiops_orbital.orbital_anomaly_detector"
        )
        self.assertEqual(
            config.bronze_checkpoint_location,
            "/Volumes/workspace/aiops_orbital/checkpoints/bronze_checkpoint",
        )

    def test_lakehouse_config_rejects_unsafe_uc_identifiers(self) -> None:
        """Verifica que identificadores SQL inseguros en catalog o schema son rechazados."""
        with self.assertRaises(ValueError):
            LakehouseConfig.from_args_and_env(["--catalog", "workspace; DROP TABLE x"])
        with self.assertRaises(ValueError):
            LakehouseConfig.from_args_and_env(["--schema", "bad-schema"])

    def test_circular_orbit_vis_viva_matches_theoretical_energy(self) -> None:
        """Verifica que la energía específica en órbita circular es -mu / (2 * r)."""
        kerbin = BODY_CONSTANTS["Kerbin"]
        radius = kerbin.radius + 100000.0
        circular_speed = math.sqrt(kerbin.mu / radius)
        energy = compute_specific_orbital_energy(radius, circular_speed, "Kerbin")
        expected = -kerbin.mu / (2.0 * radius)
        self.assertAlmostEqual(energy, expected, places=4)

    def test_tsiolkovsky_and_mass_flow_consistency(self) -> None:
        """Comprueba Tsiolkovsky y caudal másico con parámetros propulsivos nominales."""
        delta_v = compute_tsiolkovsky_delta_v(
            total_mass_kg=40000.0, dry_mass_kg=10000.0, specific_impulse_s=300.0
        )
        self.assertAlmostEqual(delta_v, 300.0 * 9.80665 * math.log(4.0), places=6)

        mdot = compute_theoretical_mass_flow(thrust_n=850000.0, specific_impulse_s=310.0)
        self.assertAlmostEqual(mdot, 850000.0 / (310.0 * 9.80665), places=6)

    def test_mlflow_feature_columns_exist_in_gold_builder(self) -> None:
        """Verifica por inspección AST que cada feature de MLflow se produce en Gold."""
        repo_root = Path(__file__).resolve().parents[1]
        gold_source = (
            repo_root / "databricks" / "gold" / "build_flight_features_gold.py"
        ).read_text(encoding="utf-8")
        mlops_source = (
            repo_root / "databricks" / "mlops" / "train_anomaly_detector.py"
        ).read_text(encoding="utf-8")

        mlops_tree = ast.parse(mlops_source)
        feature_cols: list[str] = []
        for node in mlops_tree.body:
            if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
                if node.target.id == "ANOMALY_FEATURE_COLUMNS" and isinstance(
                    node.value, ast.Tuple
                ):
                    feature_cols = [
                        elt.value
                        for elt in node.value.elts
                        if isinstance(elt, ast.Constant) and isinstance(elt.value, str)
                    ]

        self.assertGreaterEqual(len(feature_cols), 20)
        for col in feature_cols:
            self.assertIn(f'"{col}"', gold_source, f"Falta columna Gold para MLflow: {col}")


@unittest.skipUnless(HAS_SKLEARN_AND_PANDAS, "Requiere scikit-learn y pandas instalados")
class TestAnomalyPipelineExecution(unittest.TestCase):
    """Ejecuta el entrenamiento causal IsolationForest con datos sintéticos Gold."""

    def test_causal_split_and_isolation_forest_scoring(self) -> None:
        """Valida split causal por misión y métricas reproducibles sin fuga temporal."""
        import numpy as np
        import pandas as pd

        from databricks.mlops.train_anomaly_detector import (
            ANOMALY_FEATURE_COLUMNS,
            TrainingHyperparameters,
            build_anomaly_pipeline,
            evaluate_anomaly_scores,
            split_train_test_causally,
        )

        rng = np.random.default_rng(42)
        rows = []
        for mission_idx in range(3):
            for win_idx in range(12):
                record = {
                    "mission_id": f"mission_{mission_idx:02d}",
                    "window_index": win_idx,
                }
                for col in ANOMALY_FEATURE_COLUMNS:
                    record[col] = float(rng.normal(loc=10.0, scale=1.0))
                rows.append(record)

        frame = pd.DataFrame(rows)
        train_df, test_df = split_train_test_causally(frame, test_ratio=0.33)
        self.assertTrue(set(train_df["mission_id"]).isdisjoint(set(test_df["mission_id"])))

        pipeline = build_anomaly_pipeline(TrainingHyperparameters(n_estimators=20, random_state=42))
        train_x = train_df.loc[:, list(ANOMALY_FEATURE_COLUMNS)]
        test_x = test_df.loc[:, list(ANOMALY_FEATURE_COLUMNS)]
        pipeline.fit(train_x)
        metrics = evaluate_anomaly_scores(pipeline, train_x, test_x)
        self.assertIn("test_anomaly_rate", metrics)
        self.assertGreater(metrics["train_windows"], 0.0)
        self.assertGreater(metrics["test_windows"], 0.0)


if __name__ == "__main__":
    unittest.main()
